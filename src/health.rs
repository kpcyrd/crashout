use crate::net::Exit;
use std::collections::VecDeque;
use tokio::time::{self, Duration, Interval};

// const HEALTH_SLIDING_WINDOW: usize = 120;
const HEALTH_SLIDING_WINDOW: usize = 30;
const SLOT_DURATION: Duration = Duration::from_secs(1);

pub struct Health {
    slots: VecDeque<Slot>,
    interval: Interval,
}

impl Health {
    // Returns the mean rejection percentage across nonempty one-second slots.
    // 0% means no rejections (or no observations), 100% means all rejections.
    pub fn stats(&self) -> u8 {
        let mut rejection_rates = 0.0;
        let mut observed_slots = 0;
        for slot in &self.slots {
            if slot.accepted == 0 && slot.rejected == 0 {
                continue;
            }
            let accepted = slot.accepted as f64;
            let rejected = slot.rejected as f64;
            rejection_rates += rejected / (accepted + rejected);
            observed_slots += 1;
        }
        if observed_slots == 0 {
            return 0;
        }
        (rejection_rates * 100.0 / f64::from(observed_slots)) as u8
    }

    fn current(&mut self) -> Option<&mut Slot> {
        self.slots.back_mut()
    }

    pub fn accepted(&mut self) {
        if let Some(current) = self.current() {
            current.accepted = current.accepted.saturating_add(1);
        }
    }

    pub fn rejected(&mut self) {
        if let Some(current) = self.current() {
            current.rejected = current.rejected.saturating_add(1);
        }
    }

    pub fn add(&mut self, exit: Exit) {
        match exit {
            Exit::Rejected => {
                self.rejected();
            }
            Exit::Accepted => {
                self.accepted();
            }
        }
    }

    pub async fn tick(&mut self) {
        self.interval.tick().await;
    }

    pub fn advance_slot(&mut self) {
        while self.slots.len() >= HEALTH_SLIDING_WINDOW {
            self.slots.pop_front();
        }
        self.slots.push_back(Default::default());
    }
}

impl Default for Health {
    fn default() -> Self {
        let mut slots = VecDeque::with_capacity(HEALTH_SLIDING_WINDOW);
        slots.push_back(Default::default());
        Self {
            slots,
            // Default MissedTickBehavior is Burst
            interval: time::interval(SLOT_DURATION),
        }
    }
}

#[derive(Default)]
struct Slot {
    accepted: u64,
    rejected: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_health_stats() {
        let mut health = Health::default();
        assert_eq!(health.stats(), 0);
        health.add(Exit::Accepted);
        assert_eq!(health.stats(), 0);
        health.add(Exit::Rejected);
        assert_eq!(health.stats(), 50);
    }

    #[tokio::test]
    async fn test_health_advance_slot() {
        let mut health = Health::default();
        assert_eq!(health.slots.len(), 1);
        for _ in 0..(HEALTH_SLIDING_WINDOW * 2) {
            health.advance_slot();
        }
        assert_eq!(health.slots.len(), HEALTH_SLIDING_WINDOW);
    }

    #[tokio::test]
    async fn test_sliding_trend() {
        let mut health = Health::default();

        // Add a large number of successful ones
        for _ in 0..HEALTH_SLIDING_WINDOW {
            health.accepted();
        }

        // Fill half the window with 50/50
        for _ in 0..(HEALTH_SLIDING_WINDOW / 2) {
            health.advance_slot();
            health.accepted();
            health.rejected();
        }

        assert_eq!(health.stats(), 46);

        // Fill the other half with 50/50
        for _ in 0..HEALTH_SLIDING_WINDOW {
            health.advance_slot();
            health.accepted();
            health.rejected();
        }

        assert_eq!(health.stats(), 50);
    }

    #[tokio::test]
    async fn test_recovery_is_weighted_by_time_not_volume() {
        let mut health = Health::default();
        for second in 0..HEALTH_SLIDING_WINDOW {
            if second > 0 {
                health.advance_slot();
            }
            if second < 7 {
                health.current().unwrap().rejected = 10_000;
            } else {
                health.accepted();
            }
        }

        assert_eq!(health.stats(), 23);
        health.advance_slot();
        health.accepted();
        assert_eq!(health.stats(), 20);
    }

    #[tokio::test]
    async fn test_empty_slots_are_not_observations() {
        let mut health = Health::default();
        health.rejected();
        for _ in 0..5 {
            health.advance_slot();
        }
        assert_eq!(health.stats(), 100);
        health.accepted();
        assert_eq!(health.stats(), 50);
        for _ in 0..HEALTH_SLIDING_WINDOW {
            health.advance_slot();
        }
        assert_eq!(health.stats(), 0);
    }

    #[tokio::test]
    async fn test_large_slot_counts_do_not_overflow() {
        let mut health = Health::default();
        let slot = health.current().unwrap();
        slot.accepted = u64::MAX;
        slot.rejected = u64::MAX;
        assert_eq!(health.stats(), 50);
    }
}
