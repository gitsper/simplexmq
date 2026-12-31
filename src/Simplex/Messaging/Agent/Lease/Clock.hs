{-# LANGUAGE CPP #-}
{-# LANGUAGE NamedFieldPuns #-}

-- | Time for the lease fence. The fence asks "how long ago was this router session confirmed live", and the answer
-- must include the time the device was suspended. GHC's monotonic time stops during suspend on Linux and Android,
-- and the wall clock can be set. So a reading has both the wall time and a clock that counts through suspend where
-- there is one, and the elapsed time is known only when the two agree. When they don't, the caller must treat the
-- confirmation as expired and confirm again: the fence fails closed.
module Simplex.Messaging.Agent.Lease.Clock
  ( FenceTime (..),
    getFenceTime,
    fenceElapsed,
    fenceClockTolerance,
    fenceSendDeadline,
    FenceConfig (..),
    defaultFenceConfig,
    confirmedLive,
    fenceOpen,
  )
where

import Data.Int (Int64)
import Data.Time.Clock (NominalDiffTime, UTCTime, diffUTCTime, getCurrentTime)
import System.Clock (Clock (..), getTime, toNanoSecs)

-- | The steady clock first: readings of one process are ordered by it.
data FenceTime = FenceTime {steadyNs :: Int64, wall :: UTCTime}
  deriving (Eq, Ord, Show)

getFenceTime :: IO FenceTime
getFenceTime = do
  steadyNs <- fromIntegral . toNanoSecs <$> getTime steadyClock
  wall <- getCurrentTime
  pure FenceTime {steadyNs, wall}

-- CLOCK_BOOTTIME counts the time in suspend. CLOCK_MONOTONIC does on Apple systems and does not on Linux;
-- where it does not, a suspend makes the two clocks disagree and the elapsed time unknown.
steadyClock :: Clock
#if defined(linux_HOST_OS)
steadyClock = Boottime
#else
steadyClock = Monotonic
#endif

-- | The clocks may differ by this much over an interval (clock slew, the time between the two readings).
fenceClockTolerance :: NominalDiffTime
fenceClockTolerance = 2

-- | δ (E9vf3; E8, R-FENCE: Δ ≥ Δ_s(1+ρ) + δ + γ): the longest time from the check of the fence before a SEND on a
-- leased connection to the moment the SMP client writes it to the connection. The client's send thread drops a SEND
-- whose check is older (or whose age the clocks do not agree on), and the delivery checks the fence again and retries
-- (Simplex.Messaging.Client, SendDeadline). So a device that was suspended or stalled after its check does not write
-- after a forcer's Δ. The forcer waits it as part of Δ (waitAged). 2 s: the check, the encryption and getting the
-- session take milliseconds when the session is there; a SEND that needs a new session (connect, handshake, a proxy
-- session) misses it once and is sent on the retry, when the session is there. It is not taken from the 2 s of the
-- clock tolerance: that one covers ρ, this one adds to Δ.
fenceSendDeadline :: NominalDiffTime
fenceSendDeadline = 2

-- | The time from the first reading to the second: the longer of the two clocks' answers.
-- Nothing when a clock went back or the clocks disagree.
fenceElapsed :: FenceTime -> FenceTime -> Maybe NominalDiffTime
fenceElapsed (FenceTime s0 w0) (FenceTime s1 w1)
  | ds < 0 || dw < 0 = Nothing
  | abs (ds - dw) > fenceClockTolerance = Nothing
  | otherwise = Just $ max ds dw
  where
    ds = fromIntegral (s1 - s0) / 1000000000
    dw = diffUTCTime w1 w0

data FenceConfig = FenceConfig
  { -- | Δ_s: how long a confirmation of a router session lasts
    fenceInterval :: NominalDiffTime,
    -- | γ: the router can deliver a message queued before its answer up to this long after the answer
    fenceGrace :: NominalDiffTime
  }

-- The values are placeholders until the forced takeover: the wait before forcing is derived from them.
defaultFenceConfig :: FenceConfig
defaultFenceConfig = FenceConfig {fenceInterval = 30, fenceGrace = 2}

-- | A session is confirmed live now by a command sent at the given time and answered. The confirmation counts from
-- the time the command was sent, or from the grace before its answer came if that is earlier (the router can
-- deliver a message queued before the answer up to the grace after it), and lasts for the interval.
-- The wait before a forced takeover covers the interval and the grace.
confirmedLive :: FenceConfig -> FenceTime -> (FenceTime, FenceTime) -> Bool
confirmedLive FenceConfig {fenceInterval, fenceGrace} now (sentAt, answeredAt) =
  case (fenceElapsed sentAt now, fenceElapsed answeredAt now) of
    (Just sinceSent, Just sinceAnswered) -> sinceSent <= fenceInterval && sinceAnswered + fenceGrace <= fenceInterval
    _ -> False

-- | The fence is open when every session with a device connection is confirmed live (and there is one).
-- The caller also checks that no message from a device waits to be processed.
fenceOpen :: FenceConfig -> FenceTime -> [Maybe (FenceTime, FenceTime)] -> Bool
fenceOpen cfg now sessions = not (null sessions) && all (maybe False $ confirmedLive cfg now) sessions
