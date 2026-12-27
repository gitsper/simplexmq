{-# LANGUAGE DataKinds #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}

module AgentTests.LeaseClockTests (leaseClockTests) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.STM (atomically)
import Control.Monad.Trans.Except (runExceptT)
import Data.Time.Clock (NominalDiffTime, addUTCTime, getCurrentTime)
import SMPClient
import Simplex.Messaging.Agent.Lease.Clock
import Simplex.Messaging.Client
import qualified Simplex.Messaging.Crypto as C
import Simplex.Messaging.Protocol
import Simplex.Messaging.Server.Env.STM (AStoreType)
import Simplex.Messaging.Transport (ASrvTransport)
import Test.Hspec hiding (fit, it)
import Util

leaseClockTests :: (ASrvTransport, AStoreType) -> Spec
leaseClockTests ps = do
  describe "elapsed time" $ do
    it "should be the time that both clocks agree on" testElapsed
    it "should be unknown when a clock went back or the clocks disagree" testElapsedUnknown
    it "should read clocks that agree" testRealClocks
  describe "confirmed sessions" $ do
    it "should confirm a session for the interval, after the grace" testConfirmedLive
    it "should open the fence only when every session is confirmed" testFenceOpen
    it "should record when an answered command was sent" $ withSmpServer ps testClientConfirmed

-- a reading the given seconds after the first one, by the steady clock and by the wall clock
later :: FenceTime -> NominalDiffTime -> NominalDiffTime -> FenceTime
later FenceTime {steadyNs, wall} steady wallDiff =
  FenceTime {steadyNs = steadyNs + round (steady * 1000000000), wall = addUTCTime wallDiff wall}

testElapsed :: IO ()
testElapsed = do
  t <- getFenceTime
  fenceElapsed t t `shouldBe` Just 0
  fenceElapsed t (later t 10 10) `shouldBe` Just 10
  -- within the tolerance: the longer of the two
  fenceElapsed t (later t 10 11.5) `shouldBe` Just 11.5
  fenceElapsed t (later t 11.5 10) `shouldBe` Just 11.5

testElapsedUnknown :: IO ()
testElapsedUnknown = do
  t <- getFenceTime
  -- the device was suspended and the steady clock stopped
  fenceElapsed t (later t 5 605) `shouldBe` Nothing
  -- the wall clock was set forward, back
  fenceElapsed t (later t 5 3600) `shouldBe` Nothing
  fenceElapsed t (later t 5 (-3600)) `shouldBe` Nothing
  fenceElapsed t (later t 5 (-0.5)) `shouldBe` Nothing
  -- readings in the wrong order
  fenceElapsed (later t 5 5) t `shouldBe` Nothing

testRealClocks :: IO ()
testRealClocks = do
  t <- getFenceTime
  threadDelay 300000
  t' <- getFenceTime
  t' `shouldSatisfy` (> t)
  case fenceElapsed t t' of
    Just d -> d `shouldSatisfy` \x -> x >= 0.3 && x < 2
    Nothing -> expectationFailure "clocks disagree"

fenceCfg :: FenceConfig
fenceCfg = FenceConfig {fenceInterval = 30, fenceGrace = 2}

testConfirmedLive :: IO ()
testConfirmedLive = do
  t <- getFenceTime
  let at d = later t d d
      live now sent answered = confirmedLive fenceCfg (at now) (at sent, at answered)
  live 0.6 0 0.5 `shouldBe` True
  -- a fast answer: the confirmation counts from the grace before the answer
  live 28.4 0 0.5 `shouldBe` True
  live 28.6 0 0.5 `shouldBe` False
  -- a slow answer: it counts from the time the command was sent
  live 30 0 5 `shouldBe` True
  live 30.2 0 5 `shouldBe` False
  -- unknown elapsed time: not confirmed
  confirmedLive fenceCfg (later t 10 700) (t, later t 1 1) `shouldBe` False

testFenceOpen :: IO ()
testFenceOpen = do
  t <- getFenceTime
  let at d = later t d d
      ok = Just (at 0, at 1)
      old = Just (at (-40), at (-39))
  fenceOpen fenceCfg (at 10) [ok] `shouldBe` True
  fenceOpen fenceCfg (at 10) [ok, ok] `shouldBe` True
  fenceOpen fenceCfg (at 10) [ok, old] `shouldBe` False
  fenceOpen fenceCfg (at 10) [ok, Nothing] `shouldBe` False
  -- no device connections: nothing confirms that this device was not replaced
  fenceOpen fenceCfg (at 10) [] `shouldBe` False

testClientConfirmed :: HasTestEnv => IO ()
testClientConfirmed = do
  g <- C.newRandom
  ts <- getCurrentTime
  let srv = SMPServer testHost testPort testKeyHash
  c <- either (fail . show) pure =<< getProtocolClient g NRMInteractive (1, srv, Nothing) defaultSMPClientConfig [] Nothing ts (\_ -> pure ())
  atomically (clientLastConfirmed c) `shouldReturn` Nothing
  t0 <- getFenceTime
  Right () <- runExceptT $ pingSMP c NRMInteractive
  t1 <- getFenceTime
  Just (sent, answered) <- atomically $ clientLastConfirmed c
  (t0 <= sent, sent <= answered, answered <= t1) `shouldBe` (True, True, True)
  threadDelay 100000
  Right () <- runExceptT $ pingSMP c NRMInteractive
  Just (sent', answered') <- atomically $ clientLastConfirmed c
  (sent' > answered, answered' >= sent') `shouldBe` (True, True)
  closeProtocolClient c
