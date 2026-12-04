use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitDecision {
    Allowed,
    Warning,
    Ban,
}

#[derive(Debug, Default)]
struct UserState {
    message_times: VecDeque<Instant>,
    warned: bool,
}

#[derive(Debug)]
pub struct RateLimiter {
    max_messages: usize,
    window: Duration,
    users: HashMap<i64, UserState>,
    last_sweep: Option<Instant>,
}

impl RateLimiter {
    pub fn new(max_messages: usize, window: Duration) -> Self {
        assert!(max_messages > 0, "max_messages must be positive");
        assert!(!window.is_zero(), "window must be positive");

        Self {
            max_messages,
            window,
            users: HashMap::new(),
            last_sweep: None,
        }
    }

    pub fn check_user_rate_limit(&mut self, user_id: i64, now: Instant) -> RateLimitDecision {
        if self
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= self.window)
        {
            self.users.retain(|_, state| {
                state
                    .message_times
                    .back()
                    .is_some_and(|last| now.saturating_duration_since(*last) < self.window)
            });
            self.last_sweep = Some(now);
        }
        let state = self.users.entry(user_id).or_default();

        while state
            .message_times
            .front()
            .is_some_and(|timestamp| now.duration_since(*timestamp) >= self.window)
        {
            state.message_times.pop_front();
        }

        if state.message_times.len() >= self.max_messages {
            if state.warned {
                RateLimitDecision::Ban
            } else {
                state.warned = true;
                RateLimitDecision::Warning
            }
        } else {
            state.message_times.push_back(now);
            state.warned = false;
            RateLimitDecision::Allowed
        }
    }

    pub fn clear_user(&mut self, user_id: i64) {
        self.users.remove(&user_id);
    }
}

#[cfg(test)]
mod tests {
    use super::{RateLimitDecision, RateLimiter};
    use std::time::{Duration, Instant};

    #[test]
    fn warns_then_bans_after_the_user_ignores_the_warning() {
        let start = Instant::now();
        let mut limiter = RateLimiter::new(2, Duration::from_secs(60));

        assert_eq!(
            limiter.check_user_rate_limit(7, start),
            RateLimitDecision::Allowed
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(1)),
            RateLimitDecision::Allowed,
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(2)),
            RateLimitDecision::Warning,
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(3)),
            RateLimitDecision::Ban,
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(4)),
            RateLimitDecision::Ban,
        );
    }

    #[test]
    fn expired_window_resets_the_warning() {
        let start = Instant::now();
        let mut limiter = RateLimiter::new(1, Duration::from_secs(60));

        assert_eq!(
            limiter.check_user_rate_limit(7, start),
            RateLimitDecision::Allowed
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(1)),
            RateLimitDecision::Warning,
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(60)),
            RateLimitDecision::Allowed,
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(61)),
            RateLimitDecision::Warning,
        );
    }

    #[test]
    fn tracks_users_independently() {
        let start = Instant::now();
        let mut limiter = RateLimiter::new(1, Duration::from_secs(60));

        assert_eq!(
            limiter.check_user_rate_limit(7, start),
            RateLimitDecision::Allowed
        );
        assert_eq!(
            limiter.check_user_rate_limit(8, start),
            RateLimitDecision::Allowed
        );
        assert_eq!(
            limiter.check_user_rate_limit(7, start + Duration::from_secs(1)),
            RateLimitDecision::Warning,
        );
        assert_eq!(
            limiter.check_user_rate_limit(8, start + Duration::from_secs(1)),
            RateLimitDecision::Warning,
        );
    }

    #[test]
    fn traffic_from_other_users_reclaims_inactive_limiter_state() {
        let start = Instant::now();
        let mut limiter = RateLimiter::new(1, Duration::from_secs(60));
        for id in 1..100 {
            limiter.check_user_rate_limit(id, start);
        }
        assert_eq!(limiter.users.len(), 99);
        limiter.check_user_rate_limit(100, start + Duration::from_secs(60));
        assert_eq!(limiter.users.len(), 1);
    }
}
