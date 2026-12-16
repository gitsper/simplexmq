{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Messages between the devices of one user (floating endpoints).
--
-- They are sent as the body of A_MSG on the connections between the devices, so the agent protocol has no new
-- message tags, and contacts never receive them.
module Simplex.Messaging.Agent.Lease.Protocol
  ( DeviceMsg (..),
    LeaseMsg (..),
    LeaseVersion,
    currentLeaseVersion,
  )
where

import qualified Data.Attoparsec.ByteString.Char8 as A
import Data.ByteString.Char8 (ByteString)
import Data.Word (Word16)
import Simplex.Messaging.Encoding

type LeaseVersion = Word16

currentLeaseVersion :: LeaseVersion
currentLeaseVersion = 1

-- | The body of A_MSG on a connection between two devices of the user.
data DeviceMsg
  = -- | processed by the agent
    DMLease LeaseMsg
  | -- | passed to the client
    DMClient ByteString
  deriving (Eq, Show)

-- | The lease messages are defined with the lease itself; until then the agent does not interpret them.
newtype LeaseMsg = LeaseMsg ByteString
  deriving (Eq, Show)

instance Encoding DeviceMsg where
  smpEncode = \case
    DMLease (LeaseMsg s) -> smpEncode ('L', Tail s)
    DMClient s -> smpEncode ('C', Tail s)
  smpP =
    A.anyChar >>= \case
      'L' -> DMLease . LeaseMsg . unTail <$> smpP
      'C' -> DMClient . unTail <$> smpP
      _ -> fail "bad DeviceMsg"
