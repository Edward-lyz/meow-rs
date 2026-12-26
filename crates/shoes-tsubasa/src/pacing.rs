//! Estimate each sending direction from authenticated receiver measurements.
//! The budget includes parity and retransmissions, while application goodput
//! counts only newly delivered bytes. Never infer capacity from an idle gap.
use crate::history::{Estimate, History, Source, unix_time};
use std::time::{Duration, Instant};

const START: u64 = 60_000_000;
const FLOOR: u64 = 18_000_000;
#[derive(Clone, Copy)]
pub(crate) struct Feedback {
    pub number: u64,
    pub delivered: u64,
    pub bytes: u64,
    pub micros: u64,
    pub useful: Option<u64>,
}

pub(crate) struct Budget {
    ceiling: u64,
    target: u64,
    adaptive: bool,
    limited: u32,
    sent: u64,
    previous: Option<Feedback>,
    sustained: u8,
    underfilled: u8,
    min_rtt: Duration,
    min_at: Instant,
    last_log: Option<Instant>,
    last_observed: Option<Instant>,
    history: Option<History>,
    stable: Option<Estimate>,
    best: Option<(u64, u64, Instant)>,
    weak: u8,
}
impl Budget {
    pub fn new(ceiling: u64, adaptive: bool) -> Self {
        Self {
            ceiling,
            target: if adaptive {
                ceiling.min(START)
            } else {
                ceiling
            },
            adaptive,
            limited: 0,
            sent: 0,
            previous: None,
            sustained: 0,
            underfilled: 0,
            min_rtt: Duration::MAX,
            min_at: Instant::now(),
            last_log: None,
            last_observed: None,
            history: None,
            stable: None,
            best: None,
            weak: 0,
        }
    }
    pub fn attach(&mut self, history: History) {
        if let Some(v) = history.last() {
            self.target = v.safe_bps.clamp(self.ceiling.min(FLOOR), self.ceiling);
            self.stable = Some(v);
            tracing::info!(
                restored_bps = self.target,
                delivered_bps = v.delivered_bps,
                age_s = unix_time().saturating_sub(v.updated_unix),
                "Tsubasa restored path estimate"
            );
        }
        self.history = Some(history);
    }
    pub fn probe_delay(&self, interval: Duration) -> Duration {
        self.stable.map_or(Duration::ZERO, |e| {
            interval.saturating_sub(Duration::from_secs(
                unix_time().saturating_sub(e.updated_unix),
            ))
        })
    }
    pub fn begin_probe(&mut self, now: Instant, interval: Duration) -> Option<u64> {
        if !self.adaptive
            || self
                .last_observed
                .is_some_and(|t| now.saturating_duration_since(t) < interval / 2)
            || self
                .history
                .as_ref()
                .is_some_and(|s| !s.claim(now, interval))
        {
            return None;
        }
        self.reset_window();
        // Probe beyond the last sustainable point only when the path is
        // quiet. A probing rate is never installed as a measured capacity.
        Some(
            if self.stable.is_some() {
                self.target.saturating_mul(115) / 100
            } else {
                self.target
            }
            .min(self.ceiling),
        )
    }
    pub fn bytes_per_sec(&self) -> usize {
        (self.target / 8) as usize
    }
    pub fn limited(&mut self) {
        self.limited = self.limited.saturating_add(1);
    }
    pub fn sent(&mut self, n: usize) {
        self.sent = self.sent.saturating_add(n as u64);
    }
    pub fn reset_window(&mut self) {
        self.previous = None;
        self.sustained = 0;
        self.underfilled = 0;
        self.weak = 0;
        self.limited = 0;
        self.sent = 0;
    }
    pub fn observe(&mut self, now: Feedback, rtt: Duration) {
        if !self.adaptive {
            return;
        }
        let Some(prev) = self.previous else {
            self.reset_window();
            self.previous = Some(now);
            return;
        };
        if now.number <= prev.number
            || now.delivered < prev.delivered
            || now.bytes < prev.bytes
            || now.micros <= prev.micros
        {
            return;
        }
        let us = now.micros - prev.micros;
        let span = now.number - prev.number;
        let period = rtt.clamp(Duration::from_millis(120), Duration::from_millis(500));
        if us < period.as_micros() as u64 {
            return;
        }
        self.previous = Some(now);
        let limited = std::mem::take(&mut self.limited);
        let sent = std::mem::take(&mut self.sent);
        let received = now.bytes - prev.bytes;
        // Require sustained demand, not one stall before a small response.
        // At least half of this window's budget must have been sent.
        let expected = self.target * us.min(1_500_000) / 8_000_000;
        if us > 1_500_000 || span < 48 || received < 32_768 || limited < 2 || sent < expected / 2 {
            self.sustained = 0;
            self.underfilled = 0;
            self.weak = 0;
            return;
        }
        let delivery = received.saturating_mul(8_000_000) / us;
        let loss = (span
            .saturating_sub(now.delivered - prev.delivered)
            .saturating_mul(1000)
            / span)
            .min(1000) as u16;
        // Reordering can release several windows of application data at once.
        // Ignore implausible bursts for optimization, but still use wire loss.
        let useful = now
            .useful
            .zip(prev.useful)
            .and_then(|(a, b)| a.checked_sub(b))
            .map(|d| d.saturating_mul(8_000_000) / us)
            .filter(|&v| v <= self.target.saturating_mul(2));
        if delivery == 0 || delivery > self.ceiling.saturating_mul(3) {
            self.sustained = 0;
            self.underfilled = 0;
            return;
        }
        self.adjust(Source::Traffic, self.target, delivery, useful, loss, rtt);
    }
    pub fn probe_result(&mut self, offered: u64, delivered: u64, loss: u16, rtt: Duration) {
        self.reset_window();
        if self.adaptive && offered > 0 && offered <= self.ceiling && delivered > 0 && loss <= 1000
        {
            self.adjust(
                Source::Probe,
                offered,
                delivered.min(offered),
                None,
                loss,
                rtt,
            );
        }
    }
    fn adjust(
        &mut self,
        source: Source,
        offer: u64,
        delivery: u64,
        useful: Option<u64>,
        loss: u16,
        rtt: Duration,
    ) {
        let now = Instant::now();
        let rtt = rtt.clamp(Duration::from_millis(1), Duration::from_secs(5));
        if rtt < self.min_rtt || self.min_at.elapsed() > Duration::from_secs(600) {
            self.min_rtt = rtt;
            self.min_at = now;
        }
        let queued = rtt > self.min_rtt + self.min_rtt / 3 + Duration::from_millis(10);
        let ratio = delivery.saturating_mul(100) / offer;
        let before = self.target;
        let floor = self.ceiling.min(FLOOR);
        // The home path can drop 10–15% even at the minimum rate. Offer
        // small steps only when two samples agree on that loss and RTT.
        // A one-off spike or a new queue must not unlock this branch.
        let stable_loss = (51..=180).contains(&loss)
            && !queued
            && self.stable.is_some_and(|old| {
                old.loss_permille.abs_diff(loss) <= 40
                    && (rtt.as_micros() as u64) <= old.rtt_us + old.rtt_us / 8 + 10_000
                    && unix_time().saturating_sub(old.updated_unix) < crate::history::TTL
            });
        // Sender pressure can fall in a different window from the
        // corresponding receiver feedback. In particular the tail of a
        // 632 KiB object can look like a fivefold reduction in capacity.
        // A short, underfilled window without a congestion signal is
        // inconclusive. It must neither lower the seed nor suppress a probe.
        if source == Source::Traffic {
            self.sustained = self.sustained.saturating_add(1);
            if ratio < 65 && !queued && loss < 150 {
                self.underfilled = self.underfilled.saturating_add(1);
                if self.underfilled < 3 {
                    return;
                }
            } else {
                self.underfilled = 0;
            }
        }
        if self
            .best
            .is_some_and(|(_, _, t)| t.elapsed() > Duration::from_secs(30))
        {
            self.best = None;
        }
        // Goodput matters more than retransmitting a larger number of bytes.
        // Two bad windows are required before backing out a failed increase.
        if let Some(good) = useful
            && good > 0
        {
            if self.best.is_none_or(|(peak, _, _)| good > peak) && !queued && loss < 150 {
                self.best = Some((good, offer, now));
                self.weak = 0;
            } else if self
                .best
                .is_some_and(|(peak, rate, _)| offer > rate && good * 100 < peak * 85)
            {
                self.weak = self.weak.saturating_add(1);
            } else {
                self.weak = 0;
            }
        }
        // Do not treat every lost packet as congestion. With no growing
        // queue and stable useful delivery, let FEC absorb random loss.
        let decision = if loss >= 250 && ratio < 72 {
            (delivery + delivery / 10).clamp(offer / 2, offer * 4 / 5)
        } else if self.weak >= 2
            && let Some((_, best, _)) = self.best
        {
            self.weak = 0;
            best
        } else if queued && ratio < 90 {
            // Drain a growing queue toward the measured rate instead of
            // iterating several small cuts well above the bottleneck.
            (delivery + delivery / 12)
                .clamp(offer / 2, offer * 9 / 10)
                .min(before)
        } else if loss >= 150 && ratio < 80 {
            (offer * 85 / 100).min(before)
        } else if source == Source::Traffic && self.underfilled >= 3 {
            (delivery + delivery / 10).clamp(offer / 2, offer * 9 / 10)
        } else if source == Source::Probe {
            if loss <= 50 && ratio >= 88 && !queued {
                delivery
            } else if stable_loss && ratio >= 80 && delivery * 100 >= before * 95 {
                // A 15% faster train sustained at least 95% of the old
                // budget after loss. Only take half the tested increase.
                (before + offer.saturating_sub(before) / 2).min(delivery * 110 / 100)
            } else if ratio < 78 || loss >= 120 {
                (delivery + delivery / 12).min(before)
            } else {
                before
            }
        } else if !queued && loss < 40 && ratio >= 85 {
            before * 5 / 4
        } else if !queued && loss <= 100 && ratio >= 77 {
            before * 108 / 100
        } else if stable_loss
            && self.sustained >= 2
            && self.weak == 0
            && ratio >= 80
            && useful.is_some_and(|good| good * 2 >= delivery)
        {
            // Require useful data, not just repair traffic, to grow on
            // a lossy path. A full window at the new rate tests the step.
            before * 105 / 100
        } else {
            before
        };
        self.target = decision.clamp(floor, self.ceiling);
        // Live backoff is immediate. Require consecutive independent
        // windows before transferring the observation to a future session.
        if source == Source::Traffic && self.sustained < 2 {
            tracing::debug!(
                from_bps = before,
                to_bps = self.target,
                "Tsubasa provisional rate"
            );
            return;
        }
        self.last_observed = Some(now);
        // Cache a rate that the receiver actually supported. Do not persist
        // an untested increase or chase an unconstrained short burst.
        let usable = delivery.saturating_mul(110) / 100;
        let proven = offer
            .min(usable)
            .min(self.target)
            .clamp(floor, self.ceiling);
        let safe = self
            .stable
            .map_or(proven, |old| {
                let previous = old.safe_bps.clamp(floor, self.ceiling);
                if proven < previous {
                    (previous + 3 * proven) / 4
                } else {
                    (previous + proven) / 2
                }
            })
            .min(self.target);
        let v = Estimate {
            updated_unix: unix_time(),
            source,
            offered_bps: offer,
            delivered_bps: delivery,
            goodput_bps: useful,
            loss_permille: loss,
            rtt_us: rtt.as_micros() as u64,
            safe_bps: safe,
            samples: self.stable.map_or(1, |old| old.samples.saturating_add(1)),
        };
        self.stable = Some(v);
        if let Some(history) = &self.history {
            history.save(v);
        }
        if source == Source::Probe
            || self
                .last_log
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(5))
        {
            self.last_log = Some(now);
            tracing::info!(?source,from_bps=before,to_bps=self.target,delivered_bps=delivery,
                goodput_bps=?useful,loss_permille=loss,rtt_ms=rtt.as_millis()as u64,cached_bps=safe,"Tsubasa wire budget");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn one_small_write_cannot_redefine_capacity() {
        let mut b = Budget::new(800_000_000, true);
        let rtt = Duration::from_millis(200);
        b.observe(
            Feedback {
                number: 0,
                delivered: 0,
                bytes: 0,
                micros: 1,
                useful: Some(0),
            },
            rtt,
        );
        b.limited();
        b.sent(8192);
        b.observe(
            Feedback {
                number: 240,
                delivered: 150,
                bytes: 90_000,
                micros: 600_001,
                useful: Some(8192),
            },
            rtt,
        );
        assert_eq!(b.target, 60_000_000);
        assert!(b.stable.is_none());
    }
    #[test]
    fn useful_throughput_regression_undoes_an_unprofitable_increase() {
        let mut b = Budget::new(800_000_000, true);
        let rtt = Duration::from_millis(230);
        b.adjust(
            Source::Traffic,
            60_000_000,
            57_000_000,
            Some(46_000_000),
            10,
            rtt,
        );
        assert_eq!(b.target, 75_000_000);
        assert!(b.stable.is_none());
        for _ in 0..2 {
            b.adjust(
                Source::Traffic,
                b.target,
                b.target,
                Some(29_000_000),
                20,
                rtt,
            );
        }
        assert_eq!(b.target, 60_000_000);
    }
    #[test]
    fn persistent_random_loss_can_recover_but_new_queue_or_worse_loss_cannot() {
        let mut b = Budget::new(800_000_000, true);
        let rtt = Duration::from_millis(252);
        b.probe_result(60_000_000, 16_000_000, 140, rtt);
        assert_eq!(b.target, FLOOR);
        b.probe_result(20_700_000, 18_069_980, 117, rtt);
        assert!(b.target > FLOOR);
        assert!(b.stable.unwrap().safe_bps > FLOOR);
        let before = b.target;
        for _ in 0..2 {
            b.adjust(
                Source::Traffic,
                b.target,
                before * 84 / 100,
                Some(before * 56 / 100),
                130,
                rtt,
            );
        }
        assert!(b.target > before);
        let higher = b.target;
        b.adjust(
            Source::Traffic,
            higher,
            higher * 83 / 100,
            Some(higher / 4),
            130,
            rtt,
        );
        assert!(b.target <= higher);
        let start = b.target;
        b.probe_result(start * 115 / 100, start, 180, rtt);
        assert!(b.target <= start);
        b.probe_result(start * 115 / 100, start * 75 / 100, 160, rtt * 2);
        assert!(b.target < start);
    }
    #[test]
    fn short_live_transfer_cannot_erase_a_good_probe() {
        let mut b = Budget::new(800_000_000, true);
        let rtt = Duration::from_millis(250);
        b.probe_result(60_000_000, 40_935_764, 140, rtt);
        let good = b.stable.unwrap();
        for _ in 0..3 {
            b.reset_window();
            b.adjust(
                Source::Traffic,
                b.target,
                12_288_559,
                Some(3_746_890),
                126,
                rtt,
            );
            assert_eq!(b.stable.unwrap().samples, good.samples);
            assert_eq!(b.stable.unwrap().safe_bps, good.safe_bps);
        }
        b.reset_window();
        b.adjust(
            Source::Traffic,
            b.target,
            15_000_000,
            Some(12_000_000),
            270,
            rtt * 2,
        );
        assert!(b.target < good.safe_bps);
        assert_eq!(b.stable.unwrap().samples, good.samples);
        b.adjust(
            Source::Traffic,
            b.target,
            19_000_000,
            Some(16_000_000),
            20,
            rtt,
        );
        assert_eq!(b.stable.unwrap().samples, good.samples + 1);
        assert!(b.stable.unwrap().safe_bps < good.safe_bps);
        let after = b.stable.unwrap().samples;
        b.adjust(
            Source::Traffic,
            b.target,
            5_108_581,
            Some(2_515_675),
            87,
            rtt,
        );
        assert_eq!(b.stable.unwrap().samples, after);
    }

    #[test]
    fn bidirectional_probes_are_paced_and_idle_learning_does_not_count_as_payload() {
        use crate::survey::Survey;
        let now = Instant::now();
        let interval = Duration::from_secs(600);
        let mut server = Budget::new(800_000_000, true);
        let mut router = Budget::new(45_000_000, true);
        let mut down = Survey::new(now, interval, true, &server);
        let mut up = Survey::new(now, interval, false, &router);
        assert!(down.deadline() < up.deadline());
        let start = down.deadline();
        for n in 0..128 {
            let at = down.deadline();
            let p = down.poll(at, &mut server).unwrap();
            assert_eq!(p[5], n);
            if n % 4 != 1 {
                let received =
                    start + Duration::from_millis(100) + Duration::from_micros(u64::from(n) * 400);
                assert!(up.input(p, received, &mut router));
                assert!(up.input(p, received, &mut router));
            }
        }
        let reply_at = up.deadline();
        let reply = up.poll(reply_at, &mut router).unwrap().to_vec();
        assert_eq!(reply[5], 96);
        assert!(down.input(&reply, reply_at + Duration::from_millis(100), &mut server));
        let sample = server.stable.unwrap();
        assert_eq!(sample.source, Source::Probe);
        assert_eq!(sample.loss_permille, 250);
        assert_eq!(sample.goodput_bps, None);
        assert!(sample.delivered_bps < 20_000_000);
        assert_eq!(server.target, 30_000_000);
        assert!(router.stable.is_none());
        assert!(down.input(&reply, reply_at + Duration::from_millis(120), &mut server));
        assert_eq!(server.stable.unwrap().samples, 1);
        let repeat = up.deadline();
        assert!(up.poll(repeat, &mut router).is_some());
        let first = up.deadline();
        for _ in 0..128 {
            let at = up.deadline();
            let p = up.poll(at, &mut router).unwrap();
            down.input(p, at + Duration::from_millis(80), &mut server);
        }
        let at = down.deadline();
        let p = down.poll(at, &mut server).unwrap();
        up.input(p, at + Duration::from_millis(80), &mut router);
        assert_eq!(router.stable.unwrap().loss_permille, 0);
        assert_eq!(router.target, 45_000_000);
        assert!(up.deadline() >= first + interval);
    }

    #[test]
    fn a_user_packet_preempts_probe_and_delayed_receipts_do_not_teach_bandwidth() {
        use crate::survey::Survey;
        let start = Instant::now();
        let mut b = Budget::new(800_000_000, true);
        let mut s = Survey::new(start, Duration::from_secs(60), false, &b);
        let due = s.deadline();
        assert!(s.poll(due, &mut b).is_some());
        s.active(due, &mut b);
        assert!(s.poll(due + Duration::from_millis(30), &mut b).is_none());
        s.input(
            &[61, 0, 0, 0, 1, 128, 0, 0, 1, 1, 0, 0, 2, 2],
            due + Duration::from_millis(100),
            &mut b,
        );
        assert!(b.stable.is_none());
    }
    #[test]
    fn sustained_delivery_probes_then_congestion_reduces_but_idle_does_not() {
        let mut p = Budget::new(40_000_000, true);
        let mut a = Feedback {
            number: 1,
            useful: None,
            delivered: 1,
            bytes: 1200,
            micros: 100,
        };
        let rtt = Duration::from_millis(200);
        p.observe(a, rtt);
        for _ in 0..4 {
            p.limited();
            p.limited();
            p.sent(2_500_000);
            a.number += 900;
            a.delivered += 900;
            a.bytes += 1_100_000;
            a.micros += 210_000;
            p.observe(a, rtt);
        }
        assert_eq!(p.target, 40_000_000);
        p.limited();
        p.limited();
        p.sent(2_500_000);
        a.number += 900;
        a.delivered += 220;
        a.bytes += 200_000;
        a.micros += 410_000;
        p.observe(a, rtt * 2);
        assert_eq!(p.target, 20_000_000);
        p.limited();
        p.limited();
        p.sent(2_500_000);
        a.number += 800;
        a.delivered += 800;
        a.bytes += 1_000_000;
        a.micros += 3_000_000;
        p.observe(a, rtt);
        assert_eq!(p.target, 20_000_000);
        a.number += 800;
        a.delivered += 800;
        a.bytes += 1_000_000;
        a.micros += 300_000;
        p.observe(a, rtt);
        assert_eq!(p.target, 20_000_000);
        assert_eq!(Budget::new(1_000_000, true).bytes_per_sec(), 125_000);
        assert_eq!(Budget::new(120_000_000, false).bytes_per_sec(), 15_000_000);
    }
}
