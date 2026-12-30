#[derive(Clone)]
struct StateFixture {
    adapter: Adapter,
    actor: Writer,
    key: String,
    delivery_id: String,
    merge_version: u64,
    source_sha256: String,
    next_pos: u64,
    next_now: u64,
}

impl StateFixture {
    fn awaiting_recheck() -> Self {
        let actor = writer();
        let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
        let g = grant(1, true);
        adapter.authorize_project(&actor, g, 10).unwrap();
        let source_sha256 = digest('a');
        let env = accepted_envelope(1, "ev-1", "del-1", 1, source_sha256.clone(), 1);
        let receipt = adapter.ingest(&actor, env, 20).unwrap();
        let Disposition::NeedsRecheck { key } = receipt.disposition else {
            panic!("expected NeedsRecheck, got {:?}", receipt.disposition);
        };
        assert_eq!(
            adapter.submissions[&key].status,
            SubmissionStatus::AwaitingRecheck
        );
        Self {
            adapter,
            actor,
            key,
            delivery_id: "del-1".into(),
            merge_version: 1,
            source_sha256,
            next_pos: 2,
            next_now: 30,
        }
    }

    fn status(&self) -> SubmissionStatus {
        self.adapter.submissions[&self.key].status
    }

    fn due_now(&self) -> u64 {
        let sub = &self.adapter.submissions[&self.key];
        let retry = sub.next_retry_at_ms.unwrap_or(0);
        let circuit = self.adapter.circuit_open_until_ms.unwrap_or(0);
        self.next_now.max(retry).max(circuit) + 10
    }

    fn recheck(&mut self) {
        let now = self.next_now;
        let fact = GatewayFact::RecheckConfirmed {
            key: self.key.clone(),
            delivery_id: self.delivery_id.clone(),
            merge_version: self.merge_version,
            source_sha256: self.source_sha256.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn dispatch(&mut self) {
        let now = self.due_now();
        let fact = GatewayFact::DispatchStarted {
            key: self.key.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn outcome_unknown(&mut self) {
        let now = self.next_now;
        let attempt = self.adapter.submissions[&self.key].attempts;
        let fact = GatewayFact::OutcomeUnknown {
            key: self.key.clone(),
            attempt,
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn confirm_absent(&mut self, http_status: u16) {
        let now = self.next_now;
        let attempt = self.adapter.submissions[&self.key].attempts;
        let fact = GatewayFact::ConfirmedAbsent {
            key: self.key.clone(),
            attempt,
            http_status,
            retry_after_ms: None,
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn authorize(&mut self, version: u64, authorized: bool) {
        let now = self.next_now;
        let g = grant(version, authorized);
        let res = self.adapter.authorize_project(&self.actor, g, now);
        res.unwrap();
        self.next_now = now + 10;
    }

    fn ingest_superseding(&mut self) {
        let now = self.next_now;
        let pos = self.next_pos;
        let auth_ver = self
            .adapter
            .projects
            .get("proj")
            .map_or(1, |g| g.authorization_version);
        let next_ver = self
            .adapter
            .final_versions
            .get("proj")
            .map_or(self.merge_version + 1, |v| v.merge_version + 1);
        let ev_id = format!("ev-sup-{pos}");
        let del_id = format!("del-sup-{pos}");
        let env = accepted_envelope(pos, &ev_id, &del_id, next_ver, digest('b'), auth_ver);
        self.adapter.ingest(&self.actor, env, now).unwrap();
        self.next_pos = pos + 1;
        self.next_now = now + 10;
    }

    fn ingest_retraction(&mut self) {
        let now = self.next_now;
        let pos = self.next_pos;
        let auth_ver = self
            .adapter
            .projects
            .get("proj")
            .map_or(1, |g| g.authorization_version);
        let ev_id = format!("ev-ret-{pos}");
        let del = &self.delivery_id;
        let env = retracted_envelope(pos, &ev_id, del, self.merge_version, auth_ver);
        self.adapter.ingest(&self.actor, env, now).unwrap();
        self.next_pos = pos + 1;
        self.next_now = now + 10;
    }

    fn reconcile(&mut self, receipt_id: &str) {
        let now = self.next_now;
        let fact = GatewayFact::Receipt {
            key: self.key.clone(),
            receipt_id: receipt_id.into(),
            source_sha256: self.source_sha256.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }
}
