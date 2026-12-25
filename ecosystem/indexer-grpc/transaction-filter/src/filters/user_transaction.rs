// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use crate::{errors::FilterError, traits::Filterable, utils::standardize_address};
use anyhow::{anyhow, Error};
use aptos_protos::transaction::v1::{
    decrypted_payload_state::DecryptedPayload, encrypted_transaction_payload::State,
    multisig_transaction_payload, transaction::TxnData, transaction_payload, EntryFunctionId,
    EntryFunctionPayload, MultisigPayload, Transaction, TransactionPayload,
};
use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};

/// We use this for UserTransactions.
/// Supports direct, multisig and decrypted entry functions.
///
/// Example:
/// ```
/// use aptos_transaction_filter::UserTransactionFilterBuilder;
///
/// let address = "0x806b27f3d7824a1d78c4291b6d0371aa693437f9eb3393c6440519c0ffaa627f";
/// let filter = UserTransactionFilterBuilder::default().sender(address).build().unwrap();
/// ```
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[derive(derive_builder::Builder)]
#[builder(setter(strip_option), default)]
pub struct UserTransactionFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(setter(into, strip_option), default)]
    pub sender: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<UserTransactionPayloadFilter>,
    #[serde(skip)]
    #[builder(setter(skip))]
    standardized_sender: OnceCell<Option<String>>,
}

impl UserTransactionFilter {
    fn get_standardized_sender(&self) -> &Option<String> {
        self.standardized_sender.get_or_init(|| {
            self.sender
                .clone()
                .map(|address| standardize_address(&address))
        })
    }
}

impl From<aptos_protos::indexer::v1::UserTransactionFilter> for UserTransactionFilter {
    fn from(proto_filter: aptos_protos::indexer::v1::UserTransactionFilter) -> Self {
        Self {
            standardized_sender: OnceCell::with_value(
                proto_filter
                    .sender
                    .as_ref()
                    .map(|address| standardize_address(address)),
            ),
            sender: proto_filter.sender,
            payload: proto_filter.payload_filter.map(|f| f.into()),
        }
    }
}

impl From<UserTransactionFilter> for aptos_protos::indexer::v1::UserTransactionFilter {
    fn from(user_transaction_filter: UserTransactionFilter) -> Self {
        Self {
            sender: user_transaction_filter.sender,
            payload_filter: user_transaction_filter.payload.map(Into::into),
        }
    }
}

impl Filterable<Transaction> for UserTransactionFilter {
    #[inline]
    fn validate_state(&self) -> Result<(), FilterError> {
        if self.sender.is_none() && self.payload.is_none() {
            return Err(Error::msg("At least one of sender or payload must be set").into());
        };
        self.payload.is_valid()?;
        Ok(())
    }

    #[inline]
    fn matches(&self, txn: &Transaction) -> bool {
        let user_request = if let Some(TxnData::User(u)) = txn.txn_data.as_ref() {
            if let Some(user_request) = u.request.as_ref() {
                user_request
            } else {
                return false;
            }
        } else {
            return false;
        };

        if let Some(sender_filter) = self.get_standardized_sender() {
            if &standardize_address(&user_request.sender) != sender_filter {
                return false;
            }
        }

        if let Some(payload_filter) = &self.payload {
            let entry_function_payload = user_request
                .payload
                .as_ref()
                .and_then(get_entry_function_payload_from_transaction_payload);
            if let Some(payload) = entry_function_payload {
                // Here we have an actual EntryFunctionPayload
                if !payload_filter.matches(payload) {
                    return false;
                }
            }
        }

        true
    }
}

/// Example:
/// ```
/// use aptos_transaction_filter::EntryFunctionFilterBuilder;
///
/// let filter = EntryFunctionFilterBuilder::default()
///   .address("0x0000000000000000000000000000000000000000000000000000000000000001")
///   .module("coin")
///   .function("transfer")
///   .build()
///   .unwrap();
/// ```
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[derive(derive_builder::Builder)]
#[builder(setter(into, strip_option), default)]
pub struct EntryFunctionFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    #[serde(skip)]
    #[builder(setter(skip))]
    standardized_address: OnceCell<Option<String>>,
}

impl EntryFunctionFilter {
    fn get_standardized_address(&self) -> &Option<String> {
        self.standardized_address.get_or_init(|| {
            self.address
                .clone()
                .map(|address| standardize_address(&address))
        })
    }
}

impl From<aptos_protos::indexer::v1::EntryFunctionFilter> for EntryFunctionFilter {
    fn from(proto_filter: aptos_protos::indexer::v1::EntryFunctionFilter) -> Self {
        Self {
            standardized_address: OnceCell::with_value(
                proto_filter
                    .address
                    .as_ref()
                    .map(|address| standardize_address(address)),
            ),
            address: proto_filter.address,
            module: proto_filter.module_name,
            function: proto_filter.function,
        }
    }
}

impl From<EntryFunctionFilter> for aptos_protos::indexer::v1::EntryFunctionFilter {
    fn from(entry_function_filter: EntryFunctionFilter) -> Self {
        Self {
            address: entry_function_filter.address,
            module_name: entry_function_filter.module,
            function: entry_function_filter.function,
        }
    }
}

impl Filterable<EntryFunctionId> for EntryFunctionFilter {
    #[inline]
    fn validate_state(&self) -> Result<(), FilterError> {
        if self.address.is_none() && self.module.is_none() && self.function.is_none() {
            return Err(anyhow!("At least one of address, name or function must be set").into());
        };
        Ok(())
    }

    #[inline]
    fn matches(&self, module_id: &EntryFunctionId) -> bool {
        if !self.function.matches(&module_id.name) {
            return false;
        }

        if self.address.is_some() || self.function.is_some() {
            if let Some(module) = &module_id.module.as_ref() {
                if !(self
                    .get_standardized_address()
                    .matches(&standardize_address(&module.address))
                    && self.module.matches(&module.name))
                {
                    return false;
                }
            } else {
                return false;
            }
        }

        true
    }
}

/// Example:
/// ```
/// use aptos_transaction_filter::{EntryFunctionFilterBuilder, UserTransactionPayloadFilterBuilder};
///
/// let entry_function_filter = EntryFunctionFilterBuilder::default()
///   .address("0x0000000000000000000000000000000000000000000000000000000000000001")
///   .module("coin")
///   .function("transfer")
///   .build()
///   .unwrap();
/// let filter = UserTransactionPayloadFilterBuilder::default()
///   .function(entry_function_filter)
///   .build()
///   .unwrap();
/// ```
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[derive(derive_builder::Builder)]
#[builder(setter(strip_option), default)]
pub struct UserTransactionPayloadFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function: Option<EntryFunctionFilter>,
}

impl From<aptos_protos::indexer::v1::UserTransactionPayloadFilter>
    for UserTransactionPayloadFilter
{
    fn from(proto_filter: aptos_protos::indexer::v1::UserTransactionPayloadFilter) -> Self {
        Self {
            function: proto_filter.entry_function_filter.map(|f| f.into()),
        }
    }
}

impl From<UserTransactionPayloadFilter>
    for aptos_protos::indexer::v1::UserTransactionPayloadFilter
{
    fn from(user_transaction_payload_filter: UserTransactionPayloadFilter) -> Self {
        Self {
            entry_function_filter: user_transaction_payload_filter.function.map(Into::into),
        }
    }
}

impl Filterable<EntryFunctionPayload> for UserTransactionPayloadFilter {
    #[inline]
    fn validate_state(&self) -> Result<(), FilterError> {
        if self.function.is_none() {
            return Err(Error::msg("At least function must be set").into());
        };
        self.function.is_valid()?;
        Ok(())
    }

    #[inline]
    fn matches(&self, payload: &EntryFunctionPayload) -> bool {
        self.function.matches_opt(&payload.function)
    }
}

/// Read the actual entry function after decryption. Payloads without a known
/// entry retain the existing behavior in the caller.
fn get_entry_function_payload_from_transaction_payload(
    payload: &TransactionPayload,
) -> Option<&EntryFunctionPayload> {
    use transaction_payload::Payload;
    match payload.payload.as_ref()? {
        Payload::EntryFunctionPayload(entry) => Some(entry),
        Payload::MultisigPayload(multisig) => multisig_entry_function(multisig),
        Payload::EncryptedTransactionPayload(encrypted) => match encrypted.state.as_ref()? {
            State::Decrypted(decrypted) => match decrypted.decrypted_payload.as_ref()? {
                DecryptedPayload::EntryFunctionPayload(entry) => Some(entry),
                DecryptedPayload::MultisigPayload(multisig) => multisig_entry_function(multisig),
                DecryptedPayload::ScriptPayload(_) => None,
            },
            State::FailedDecryption(_) => None,
        },
        _ => None,
    }
}

fn multisig_entry_function(payload: &MultisigPayload) -> Option<&EntryFunctionPayload> {
    match payload.transaction_payload.as_ref()?.payload.as_ref()? {
        multisig_transaction_payload::Payload::EntryFunctionPayload(entry) => Some(entry),
        multisig_transaction_payload::Payload::ScriptPayload(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BooleanTransactionFilter;
    use serde_json::json;

    const DECIBEL: &str = "0x50ead22afd6ffd9769e3b3d6e0e64a2a350d68e8b102c4e72e33d0b8cfdfdb06";
    const AGENT: &str = "0x1419827858eb7775c3d499c304a4b57431e1e03390c94570afaee8fe401c2e54";

    #[test]
    fn decrypted_agent_trade_is_kept_by_the_indexer_filter() {
        // This fixture retains the fields inspected by the filter from Kira's
        // unfiltered RawData response for mainnet version 8649227027.
        let json: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/decrypted-agent-8649227027.json"
        ))
        .unwrap();
        let txn: Transaction = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(txn.version, 8649227027);
        let filter = |address| {
            serde_json::from_value::<BooleanTransactionFilter>(json!({
                "and": [
                    {"type": "TransactionRootFilter", "success": true, "txn_type": 4},
                    {"not": {"type": "UserTransactionFilter", "payload": {"function": {"address": address}}}}
                ]
            }))
            .unwrap()
        };
        let keep_non_decibel = filter(DECIBEL);
        assert!(keep_non_decibel.matches(&txn));
        assert!(!filter(AGENT).matches(&txn));

        let mut decibel = json;
        decibel["user"]["request"]["payload"]["encryptedTransactionPayload"]["decrypted"]
            ["entryFunctionPayload"]["function"]["module"]["address"] = json!(DECIBEL);
        assert!(!keep_non_decibel.matches(&serde_json::from_value(decibel).unwrap()));
    }
}
