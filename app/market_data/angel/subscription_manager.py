"""Authoritative desired/active subscription state for the Angel feed.

Desired and active sets are tracked separately; reconcile() returns the minimal
diff to send. One mode per token (no duplicate token-mode subscriptions).
Priority A is never silently dropped: exceeding the limit with A alone raises.
"""
PRIORITY_A, PRIORITY_B, PRIORITY_C = 0, 1, 2
MODE_LTP, MODE_QUOTE, MODE_SNAP = 1, 2, 3
ACTION_SUB, ACTION_UNSUB = 1, 0


class SubscriptionLimitError(RuntimeError):
    pass


class SubscriptionManager:
    def __init__(self, max_tokens=1000, batch_size=200):
        self.max_tokens, self.batch_size = max_tokens, batch_size
        self.desired = {}   # (exch, token) -> (priority, mode)
        self.active = {}    # (exch, token) -> mode
        self.rejected = []  # tokens dropped for capacity (lower priority only)

    def add(self, exchange_type, token, priority=PRIORITY_A, mode=MODE_QUOTE):
        pair = (int(exchange_type), str(token))
        cur = self.desired.get(pair)
        if cur is not None:
            self.desired[pair] = (min(cur[0], priority), max(cur[1], mode))
            return False
        self.desired[pair] = (priority, mode)
        return True

    def remove(self, exchange_type, token):
        return self.desired.pop((int(exchange_type), str(token)), None) is not None

    def _admitted(self):
        ranked = sorted(self.desired.items(), key=lambda kv: (kv[1][0], kv[0]))
        a_count = sum(1 for _, v in ranked if v[0] == PRIORITY_A)
        if a_count > self.max_tokens:
            raise SubscriptionLimitError(f"{a_count} priority-A tokens exceed limit {self.max_tokens}")
        admitted = dict(ranked[: self.max_tokens])
        self.rejected = [p for p, _ in ranked[self.max_tokens:]]
        return admitted

    def reconcile(self):
        """-> (to_subscribe, to_unsubscribe) as {(exch, mode): [tokens]}."""
        want = {p: v[1] for p, v in self._admitted().items()}
        sub, unsub = {}, {}
        for p, mode in want.items():
            if self.active.get(p) != mode:
                if p in self.active:  # mode change: unsubscribe old mode first
                    unsub.setdefault((p[0], self.active[p]), []).append(p[1])
                sub.setdefault((p[0], mode), []).append(p[1])
        for p, mode in self.active.items():
            if p not in want:
                unsub.setdefault((p[0], mode), []).append(p[1])
        return sub, unsub

    def messages(self, groups, action, correlation="nsefno"):
        out = []
        for (exch, mode), tokens in sorted(groups.items()):
            tokens = sorted(tokens)
            for i in range(0, len(tokens), self.batch_size):
                out.append({"correlationID": correlation[:10], "action": action,
                            "params": {"mode": mode, "tokenList": [
                                {"exchangeType": exch, "tokens": tokens[i:i + self.batch_size]}]}})
        return out

    def mark_sent(self, sub, unsub):
        for (exch, mode), tokens in unsub.items():
            for t in tokens:
                self.active.pop((exch, t), None)
        for (exch, mode), tokens in sub.items():
            for t in tokens:
                self.active[(exch, t)] = mode

    def reset_active(self):
        """Connection lost: nothing is subscribed server-side any more."""
        self.active.clear()

    @property
    def counts(self):
        return {"desired": len(self.desired), "active": len(self.active), "rejected": len(self.rejected)}
