use super::{AdapterRuntime, DispatchProgress, Receipt, RuntimeError};
use crate::adapter::AdapterError;
use crate::cutover_store::CutoverStore;
use crate::http_client::DispatchTarget;
use crate::problem_pass::{equal_shares, ratio_vector, StagedProblemPass};
use std::collections::BTreeMap;

impl AdapterRuntime {
    pub(super) async fn commit_receipt(
        &mut self,
        target: &DispatchTarget,
        receipt: Receipt,
        ts: u64,
        progress: &mut DispatchProgress,
    ) -> Result<bool, RuntimeError> {
        // Under the tick lock, freeze one capture-time split for all receipts.
        if progress.ratios.is_none() {
            let mut ratios = ratio_vector(&self.store.member_balances()?);
            if ratios.is_empty() {
                ratios = equal_shares(&self.capture_roster().await?);
            }
            progress.ratios = Some(ratios);
        }
        let prior = self.adapter.clone();
        let result = self.persist_reconciled_with_staged_pass(
            target,
            receipt,
            ts,
            progress.ratios.as_ref().unwrap().clone(),
        );
        if let Err(error) = result {
            // Restore the pre-receipt snapshot, including circuit counters and
            // the guard. Only a conflict for this specific attempt is local.
            self.adapter = prior;
            let key = &target.submission_key;
            if !matches!(&error, RuntimeError::Adapter(AdapterError::ReceiptConflict(k)) if k == key)
            {
                return Err(error);
            }
            let sub = self.adapter.submissions.get_mut(key).unwrap();
            if !sub.dispatch_conflicted {
                sub.dispatch_conflicted = true;
                self.adapter.persist(&self.writer, &self.config.db_path)?;
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Commit the receipt and its staged pass in one SQLite transaction.
    fn persist_reconciled_with_staged_pass(
        &mut self,
        target: &DispatchTarget,
        receipt: Receipt,
        ts: u64,
        ratios: BTreeMap<String, f64>,
    ) -> Result<(), RuntimeError> {
        let Receipt {
            receipt_id: receipt_key,
            source_sha256,
            run_id,
            version,
            total_points,
        } = receipt;
        let desk = target.desk_or(&self.config.desk);
        self.adapter.record_desk_receipt(
            &self.writer,
            desk,
            target.submission_key.clone(),
            receipt_key.to_owned(),
            source_sha256,
            ts,
        )?;
        let now = ts as f64 / 1000.0;
        let pass = StagedProblemPass {
            receipt_key,
            task_id: target.task_id.clone(),
            desk: Some(desk.to_owned()),
            ratio_vector: ratios,
            captured_at: now,
            gap: Some(target.task_id.clone()),
            run_id,
            version,
            total_points,
            ..Default::default()
        };
        let (desk, data_json) = CutoverStore::prepare_staged_pass_row(&pass)?;
        let desk = desk.to_string();
        self.adapter
            .persist_with(&self.writer, &self.config.db_path, |tx| {
                let inserted = CutoverStore::insert_staged_pass_row(
                    tx,
                    &desk,
                    &pass.receipt_key,
                    &pass.task_id,
                    &data_json,
                    now,
                )?;
                if !inserted
                    && !CutoverStore::owns_staged_pass(tx, &desk, &pass.receipt_key, target)?
                {
                    return Err(AdapterError::ReceiptConflict(target.submission_key.clone()));
                }
                Ok(())
            })?;
        Ok(())
    }
}
