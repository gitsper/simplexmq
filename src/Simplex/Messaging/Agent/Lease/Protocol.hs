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
    reportMarker,
    stateDoneMarker,
    grantPartSize,
    LeaseVersion,
    currentLeaseVersion,
  )
where

import qualified Data.Attoparsec.ByteString.Char8 as A
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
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
  | -- | the end of what the sender knows of the leases, sent again after the ratchet of the connection was agreed
    -- again (and after the user confirmed the receiving device again): a message of the sender that the receiving
    -- device could not decrypt is no longer missed there after this (E9f3; E8, F18 and F19). Sent as a request for
    -- the connection with an empty ID, which builds of the fork without it ignore (no connection has that ID): a
    -- plain LMConfirmed of such a build does not say that the leases were sent again.
    LMStateEnd
  | -- | R-REPORT (E9vf3b; E8, task 322): the sender read the notice of the forced takeover of the connection with this
    -- epoch, and a SEND of it to the peer that it made while it held the connection may reach the router at a time
    -- that it does not know (it is "dirty", see setConnSendDirty). The device that holds the connection in the chain of
    -- that takeover agrees the keys with the peer once more. Nothing else is carried: the holder can only agree the
    -- keys again. Sent as a request for the connection with an ID that no connection has (reportMarker, then the
    -- connection and the epoch), which builds of the fork without it ignore (as with LMStateEnd): their parse failure of an
    -- unknown tag would leave the message of the device unacknowledged, and the lease fence closed, for good.
    LMReport {connId :: ByteString, epoch :: Epoch}
  | -- | E9vf10c (E8, research/E8-check-E9vf10-forget.md): the end of what the sender knows of the leases, sent by its
    -- client when the restored main device asked for it ("state?", with this ID) after the removal of a forgotten
    -- device was committed, and after the sender forgot that device too. Only the answer to that request ends the
    -- quarantine that the forget set again (an older LMStateEnd does not). Encoded as LMReport (stateDoneMarker), so
    -- builds without it ignore it.
    LMStateDone {askId :: Int64}
  deriving (Eq, Show)

-- | The start of the ID in a request that is an LMReport: connection IDs are base64url, and none starts with a zero byte.
reportMarker :: ByteString
reportMarker = B.cons '\0' "D"

-- | The start of the ID in a request that is an LMStateDone (E9vf10c).
stateDoneMarker :: ByteString
stateDoneMarker = B.cons '\0' "S"

instance Encoding LeaseMsg where
  smpEncode = \case
    LMReq connId -> smpEncode ('R', connId)
    LMGrant connId epoch fe partNo parts part -> smpEncode ('G', connId, epoch, fe, partNo, parts, Tail part)
    LMForced connId epoch -> smpEncode ('F', connId, epoch)
    LMRemoved -> smpEncode 'X'
    LMConfirmed -> smpEncode 'K'
    LMStateEnd -> smpEncode ('R', B.empty)
    LMReport connId epoch -> smpEncode ('R', reportMarker <> smpEncode (connId, epoch))
    LMStateDone askId -> smpEncode ('R', stateDoneMarker <> smpEncode askId)
  smpP =
    A.anyChar >>= \case
      'R' ->
        smpP >>= \cId ->
          if B.null cId
            then pure LMStateEnd
            else case B.stripPrefix reportMarker cId of
              Just report -> either fail (pure . uncurry LMReport) $ smpDecode report
              Nothing -> case B.stripPrefix stateDoneMarker cId of
                Just done -> either fail (pure . LMStateDone) $ smpDecode done
                Nothing -> pure $ LMReq cId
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
