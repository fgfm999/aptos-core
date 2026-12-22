// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! A gap grant is derived from a bounded chain of immutable formal write sets.
//! It is consumed by the private Shadow manager, never by consensus execution.
use aptos_crypto::HashValue;
use aptos_types::{
    access_path::Path,
    block_executor::transaction_slice_metadata::TransactionSliceMetadata,
    state_store::{state_key::inner::StateKeyInner, StateView, StateViewId},
    transaction::TransactionOutput,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Scope {
    pub epoch: u64,
    pub generation: u64,
    pub tree: u64,
    pub window: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Step {
    scope: Scope,
    id: HashValue,
    parent: HashValue,
    first: u64,
    next: u64,
    barrier: Option<&'static str>,
}

fn check_key(key: &StateKeyInner) -> Result<(), &'static str> {
    match key {
        StateKeyInner::TableItem { .. } => Ok(()),
        StateKeyInner::Raw(_) | StateKeyInner::TradingNative(_) => Err("unsupported_key"),
        StateKeyInner::AccessPath(p) => {
            match bcs::from_bytes::<Path>(&p.path).map_err(|_| "unknown_path")? {
                Path::Code(_) => Err("code_write"),
                Path::Resource(tag) | Path::ResourceGroup(tag) => {
                    // Environment::new, get_gas_parameters and KeylessGroupResource.
                    // Reject these modules at any address, including changes reverted later.
                    if matches!(
                        tag.module.as_str(),
                        "features"
                            | "chain_id"
                            | "reconfiguration"
                            | "gas_schedule"
                            | "storage_gas"
                            | "hot_state_config"
                            | "keyless_account"
                    ) {
                        Err("environment_write")
                    } else {
                        Ok(())
                    }
                },
            }
        },
    }
}

pub fn audit(outputs: &[TransactionOutput]) -> Result<(), &'static str> {
    if outputs.is_empty() {
        return Err("empty_output");
    }
    for output in outputs {
        let writes = output.write_set();
        if writes.has_native_positions()
            || writes.has_native_orders()
            || writes.has_native_collateral()
        {
            return Err("native_overlay");
        }
        if output.events().iter().any(|e| e.is_new_epoch_event()) {
            return Err("reconfiguration");
        }
        for (key, _) in output.write_set().write_op_iter() {
            check_key(key.inner())?;
        }
    }
    Ok(())
}

impl Step {
    pub fn scan(
        scope: Scope,
        id: HashValue,
        parent: HashValue,
        first: u64,
        outputs: &[TransactionOutput],
    ) -> Self {
        let next = first.checked_add(outputs.len() as u64);
        let barrier = if next.is_none() || outputs.iter().any(|o| !o.status().is_kept()) {
            Some("invalid_versions")
        } else {
            audit(outputs).err()
        };
        Self {
            scope,
            id,
            parent,
            first,
            next: next.unwrap_or(first),
            barrier,
        }
    }

    pub fn status(&self) -> &'static str {
        self.barrier.unwrap_or("clean")
    }
}

#[derive(Debug)]
pub struct Permit {
    anchor: HashValue,
    target: TransactionSliceMetadata,
    version: u64,
    count: u8,
}

impl Permit {
    /// Only a matching anchor approved by the comparison worker may be supplied.
    pub fn check(
        scope: Scope,
        anchor: HashValue,
        parent: HashValue,
        child: HashValue,
        version: u64,
        limit: u8,
        mut lookup: impl FnMut(HashValue) -> Result<Step, &'static str>,
    ) -> Result<Self, &'static str> {
        if !(1..=8).contains(&limit) || parent == anchor || child == anchor {
            return Err("invalid_gap");
        }
        let (mut id, mut end) = (parent, version);
        let mut visited = [child; 9];
        for n in 0..=limit {
            if id == child || visited[..n as usize].contains(&id) {
                return Err("chain_cycle");
            }
            visited[n as usize] = id;
            let step = lookup(id)?;
            if step.id != id || step.scope != scope {
                return Err("scope_changed");
            }
            if let Some(reason) = step.barrier {
                return Err(reason);
            }
            if step.next != end || step.first >= end {
                return Err("version_break");
            }
            if id == anchor {
                if visited[..=n as usize].contains(&step.parent) {
                    return Err("chain_cycle");
                }
                return Ok(Self {
                    anchor,
                    target: TransactionSliceMetadata::block(parent, child),
                    version,
                    count: n,
                });
            }
            end = step.first;
            id = step.parent;
        }
        Err("gap_too_long")
    }

    pub fn count(&self) -> u8 {
        self.count
    }
    pub(crate) fn matches(
        &self,
        last: TransactionSliceMetadata,
        current: TransactionSliceMetadata,
        view: &impl StateView,
    ) -> bool {
        matches!(last,TransactionSliceMetadata::Block{child,..} if child==self.anchor)
            && current == self.target
            && view.next_version() == self.version
            && matches!((current,view.id()),(TransactionSliceMetadata::Block{parent,..},StateViewId::BlockExecution{block_id}) if parent==block_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aptos_types::{access_path::AccessPath, state_store::state_key::StateKey};
    use move_core_types::{account_address::AccountAddress, ident_str};
    const S: Scope = Scope {
        epoch: 1,
        generation: 2,
        tree: 3,
        window: 4,
    };
    fn id(n: u8) -> HashValue {
        HashValue::new([n; 32])
    }
    fn chain(n: u8, mut change: impl FnMut(&mut Step)) -> Result<Permit, &'static str> {
        Permit::check(S, id(1), id(n + 1), id(n + 2), u64::from(n + 1), 8, |key| {
            let j = key.as_ref()[0];
            let mut step = Step::scan(
                S,
                key,
                id(j - 1),
                u64::from(j - 1),
                &[TransactionOutput::new_empty_success()],
            );
            change(&mut step);
            Ok(step)
        })
    }
    #[test]
    fn only_complete_clean_chains_pass() {
        for n in [1, 8] {
            assert_eq!(chain(n, |_| {}).unwrap().count(), n);
        }
        for n in [0, 9] {
            assert!(chain(n, |_| {}).is_err());
        }
        assert!(chain(2, |s| s.scope.tree += 1).is_err());
        assert!(chain(2, |s| s.scope.epoch += 1).is_err());
        assert!(chain(2, |s| s.scope.generation += 1).is_err());
        assert!(chain(2, |s| s.scope.window += 1).is_err());
        assert!(chain(2, |s| s.first = 0).is_err());
        assert!(chain(2, |s| s.parent = s.id).is_err());
        assert!(chain(2, |s| if s.id == id(2) {
            s.barrier = Some("code_write")
        })
        .is_err());
        assert!(chain(2, |s| if s.id == id(1) {
            s.barrier = Some("environment_write")
        })
        .is_err());
        assert!(Permit::check(S, id(1), id(2), id(3), 2, 1, |_| Err("pending")).is_err());
    }
    #[test]
    fn every_code_operation_invalidates_even_when_followed_by_a_clean_output() {
        use aptos_types::write_set::{WriteOp, WriteSet};
        for op in [
            WriteOp::legacy_creation(vec![1].into()),
            WriteOp::legacy_modification(vec![2].into()),
            WriteOp::legacy_deletion(),
        ] {
            let key = StateKey::module(&AccountAddress::new([42; 32]), ident_str!("market"));
            let changes = WriteSet::new([(key, op)]).unwrap();
            let outputs = [
                TransactionOutput::new_success_with_write_set(changes),
                TransactionOutput::new_empty_success(),
            ];
            assert_eq!(
                Step::scan(S, id(3), id(2), 12, &outputs).status(),
                "code_write"
            );
        }
        assert_eq!(audit(&[]), Err("empty_output"));
    }

    #[test]
    fn code_at_any_address_and_unknown_paths_are_barriers() {
        let key = StateKey::module(&AccountAddress::new([7; 32]), ident_str!("swap"));
        assert_eq!(check_key(key.inner()), Err("code_write"));
        assert_eq!(
            check_key(&StateKeyInner::AccessPath(AccessPath::new(
                AccountAddress::ONE,
                vec![255]
            ))),
            Err("unknown_path")
        );
        for (name, ok) in [
            ("gas_schedule", false),
            ("keyless_account", false),
            ("pool", true),
        ] {
            let path = Path::Resource(format!("0x1::{name}::Config").parse().unwrap());
            assert_eq!(
                check_key(&StateKeyInner::AccessPath(AccessPath::new(
                    AccountAddress::ONE,
                    bcs::to_bytes(&path).unwrap()
                )))
                .is_ok(),
                ok
            );
        }
    }
}
