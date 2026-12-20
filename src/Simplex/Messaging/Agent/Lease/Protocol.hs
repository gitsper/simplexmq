{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Messages between the devices of one user (floating endpoints).
--
-- They are sent as the body of A_MSG on the connections between the devices, so the agent protocol has no new
-- message tags, and contacts never receive them.
module Simplex.Messaging.Agent.Lease.Protocol
  ( DeviceMsg (..),
    LeaseMsg (..),
    Epoch (..),
    noEpoch,
    grantPartSize,
    LeaseVersion,
    currentLeaseVersion,
  )
where

import qualified Data.Attoparsec.ByteString.Char8 as A
import Data.ByteString.Char8 (ByteString)
import Data.Int (Int64)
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

-- | The lease epoch: a counter and the device that allocated it, ordered by the counter first.
data Epoch = Epoch {epochN :: Int64, epochDev :: ByteString}
  deriving (Eq, Ord, Show)

noEpoch :: Epoch
noEpoch = Epoch 0 ""

instance Encoding Epoch where
  smpEncode (Epoch n dev) = smpEncode (n, dev)
  smpP = Epoch <$> smpP <*> smpP

-- | The snapshot of a connection does not fit one message: a grant is sent in parts of this size.
grantPartSize :: Int
grantPartSize = 12000

data LeaseMsg
  = -- | the sender wants to hold the connection
    LMReq {connId :: ByteString}
  | -- | the sender gives the connection away, with its snapshot
    LMGrant {connId :: ByteString, epoch :: Epoch, forcedEpoch :: Epoch, partNo :: Word16, parts :: Word16, part :: ByteString}
  | -- | the sender took the connection without the device that had it, with this epoch (R-TAKEOVER): a device that
    -- holds the connection with an older epoch stops holding it when it reads this
    LMForced {connId :: ByteString, epoch :: Epoch}
  | -- | the sender removed the receiving device from the profile: the receiving device stops holding all connections
    -- of the user when it reads this, before it is acknowledged, and gives none
    LMRemoved
  | -- | the sender confirmed the receiving device (the user confirmed it on both): until a device has this from
    -- every device that it confirmed, it does not ask for connections or take one by force (E8, #199 comment 521,
    -- (b'): a notice of a device that the other device did not confirm yet is dropped there)
    LMConfirmed
  deriving (Eq, Show)

instance Encoding LeaseMsg where
  smpEncode = \case
    LMReq connId -> smpEncode ('R', connId)
    LMGrant connId epoch fe partNo parts part -> smpEncode ('G', connId, epoch, fe, partNo, parts, Tail part)
    LMForced connId epoch -> smpEncode ('F', connId, epoch)
    LMRemoved -> smpEncode 'X'
    LMConfirmed -> smpEncode 'K'
  smpP =
    A.anyChar >>= \case
      'R' -> LMReq <$> smpP
      'G' -> LMGrant <$> smpP <*> smpP <*> smpP <*> smpP <*> smpP <*> (unTail <$> smpP)
      'F' -> LMForced <$> smpP <*> smpP
      'X' -> pure LMRemoved
      'K' -> pure LMConfirmed
      _ -> fail "bad LeaseMsg"

instance Encoding DeviceMsg where
  smpEncode = \case
    DMLease m -> smpEncode ('L', m)
    DMClient s -> smpEncode ('C', Tail s)
  smpP =
    A.anyChar >>= \case
      'L' -> DMLease <$> smpP
      'C' -> DMClient . unTail <$> smpP
      _ -> fail "bad DeviceMsg"
