"""Business simulation: policies, claim lifecycles and injected fraud patterns.

Output is a *clean* stream in event-time order. Every event carries ground-truth labels and
the rule ids that should fire on it. Labels never travel with the event into Kafka: they
are written out-of-band, so the pipeline cannot cheat, and are used to measure the rules
engine (recall / false positives) in tests.
"""

from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

from faker import Faker

from generator.config import GeneratorConfig
from generator.domain import PRODUCTS, ProductProfile, claim_record, money, policy_record

ROUND_MULTIPLE = Decimal(1000)
ROUND_MIN = Decimal(5000)
MIN_CLAIM_DAYS = 15  # legit claims never open earlier than this after policy start
FRAUD_PATTERNS = ("early_claim", "exceeds_coverage", "round_amount", "outside_period")


@dataclass(frozen=True, slots=True)
class LabeledEvent:
    record: dict[str, Any]
    labels: tuple[str, ...] = ()
    expected_rules: tuple[str, ...] = ()

    @property
    def event_time(self) -> datetime:
        t: datetime = self.record["event_time"]
        return t


@dataclass(slots=True)
class _Policy:
    policy_id: str
    product: ProductProfile
    province: str
    coverage: Decimal
    premium: Decimal
    created_at: datetime
    start: date
    end: date
    upgrade_at: datetime | None = None
    upgraded_coverage: Decimal | None = None
    claim_seq: int = field(default=0)

    def coverage_at(self, t: datetime) -> Decimal:
        if self.upgrade_at is not None and self.upgraded_coverage and t >= self.upgrade_at:
            return self.upgraded_coverage
        return self.coverage


class ScenarioBuilder:
    def __init__(self, cfg: GeneratorConfig) -> None:
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.fake = Faker("es_ES")
        self.fake.seed_instance(cfg.seed)
        self.horizon_end = cfg.start + timedelta(days=cfg.horizon_days)
        self._events: list[LabeledEvent] = []

    # ------------------------------------------------------------------ public
    def build(self) -> list[LabeledEvent]:
        self._events = []
        for i in range(1, self.cfg.policies + 1):
            policy = self._new_policy(f"POL-{i:06d}")
            self._emit_policy_events(policy)
            self._emit_claims(policy)
            if self.rng.random() < self.cfg.burst_rate:
                self._emit_burst(policy)
        self._emit_orphan_claims()
        indexed = list(enumerate(self._events))
        indexed.sort(key=lambda p: (p[1].event_time, p[0]))
        return [ev for _, ev in indexed]

    # ---------------------------------------------------------------- policies
    def _new_policy(self, policy_id: str) -> _Policy:
        product = self.rng.choices(PRODUCTS, weights=[p.weight for p in PRODUCTS])[0]
        coverage = Decimal(self.rng.choice(product.coverage_options))
        created = self._at(
            self.cfg.start.date()
            + timedelta(days=self.rng.randint(0, int(self.cfg.horizon_days * 0.6)))
        )
        start = created.date() + timedelta(days=self.rng.randint(0, 7))
        policy = _Policy(
            policy_id=policy_id,
            product=product,
            province=self.fake.state_name(),
            coverage=coverage,
            premium=money(float(coverage) * product.premium_rate * self.rng.uniform(0.85, 1.15)),
            created_at=created,
            start=start,
            end=start + timedelta(days=364),
        )
        higher = [c for c in product.coverage_options if c > coverage]
        if higher and self.rng.random() < self.cfg.update_rate:
            earliest = created + timedelta(days=30)
            latest = min(self._at(policy.end), self.horizon_end)
            if earliest < latest:
                policy.upgrade_at = self._between(earliest, latest)
                policy.upgraded_coverage = Decimal(higher[0])
        return policy

    def _emit_policy_events(self, p: _Policy) -> None:
        self._add(self._policy_rec("policy_created", p.created_at, p, p.coverage, p.premium))
        if p.upgrade_at and p.upgraded_coverage:
            premium = money(p.premium * p.upgraded_coverage / p.coverage)
            self._add(
                self._policy_rec("policy_updated", p.upgrade_at, p, p.upgraded_coverage, premium)
            )

    # ------------------------------------------------------------------ claims
    def _claim_window(self, p: _Policy) -> tuple[datetime, datetime] | None:
        lo = self._at(p.start + timedelta(days=MIN_CLAIM_DAYS))
        hi = min(self._at(p.end), self.horizon_end)
        return (lo, hi) if lo < hi else None

    def _emit_claims(self, p: _Policy) -> None:
        window = self._claim_window(p)
        if window is None:
            return
        years = (window[1] - window[0]).days / 365
        for _ in range(self._poisson(p.product.claims_per_year * years)):
            t = self._between(*window)
            if self.rng.random() < self.cfg.fraud_rate:
                self._emit_fraud_claim(p, t)
            else:
                self._emit_legit_claim(p, t)

    def _emit_legit_claim(self, p: _Policy, t: datetime) -> None:
        claim_id = self._claim_id(p)
        amount = self._legit_amount(p, t)
        cause = self.rng.choice(p.product.causes)
        self._add(self._claim_rec("claim_opened", t, p.policy_id, claim_id, amount, cause))
        for _ in range(self.rng.randint(0, 2)):
            t = t + timedelta(days=self.rng.uniform(1, 10))
            if t >= self.horizon_end:
                return
            amount = self._non_round(
                min(money(amount * Decimal(str(self.rng.uniform(0.8, 1.2)))), self._cap(p, t))
            )
            self._add(self._claim_rec("claim_updated", t, p.policy_id, claim_id, amount))
        self._close(p.policy_id, claim_id, t, amount, paid_prob=0.85)

    def _emit_fraud_claim(self, p: _Policy, t: datetime) -> None:
        pattern = self.rng.choice(FRAUD_PATTERNS)
        amount = self._legit_amount(p, t)
        rule: str
        if pattern == "round_amount" and self._cap(p, t) < ROUND_MIN:
            pattern = "exceeds_coverage"  # coverage too small for a large round amount
        if pattern == "early_claim":
            t = self._at(p.start + timedelta(days=self.rng.randint(1, MIN_CLAIM_DAYS - 1)))
            rule = "early_claim"
        elif pattern == "exceeds_coverage":
            factor = Decimal(str(self.rng.uniform(1.1, 2.0)))
            amount = self._non_round(money(p.coverage_at(t) * factor))
            rule = "claim_exceeds_coverage"
        elif pattern == "round_amount":
            top = int(self._cap(p, t) // ROUND_MULTIPLE)
            amount = ROUND_MULTIPLE * self.rng.randint(int(ROUND_MIN // ROUND_MULTIPLE), top)
            amount = money(amount)
            rule = "suspicious_round_amount"
        else:  # outside_period
            after = self._at(p.end + timedelta(days=self.rng.randint(1, 60)))
            t = (
                after
                if after < self.horizon_end
                else self._at(p.start - timedelta(days=self.rng.randint(1, 30)))
            )
            rule = "claim_outside_policy_period"
        labels = (f"fraud:{pattern}",)
        claim_id = self._claim_id(p)
        cause = self.rng.choice(p.product.causes)
        self._add(
            self._claim_rec("claim_opened", t, p.policy_id, claim_id, amount, cause),
            labels,
            (rule,),
        )
        self._close(p.policy_id, claim_id, t, amount, paid_prob=0.0, labels=labels)

    def _emit_burst(self, p: _Policy) -> None:
        """4-5 claims within 20 days: 4th onwards must trip high_claim_frequency (max 3/30d)."""
        window = self._claim_window(p)
        if window is None or (window[1] - window[0]).days < 25:
            return
        t0 = self._between(window[0], window[1] - timedelta(days=21))
        offsets = sorted(self.rng.uniform(0, 20) for _ in range(self.rng.randint(4, 5)))
        for i, off in enumerate(offsets):
            t = t0 + timedelta(days=off)
            claim_id = self._claim_id(p)
            amount = self._legit_amount(p, t)
            expected = ("high_claim_frequency",) if i >= 3 else ()
            labels = ("fraud:claim_burst",)
            rec = self._claim_rec(
                "claim_opened", t, p.policy_id, claim_id, amount, self.rng.choice(p.product.causes)
            )
            self._add(rec, labels, expected)
            self._close(p.policy_id, claim_id, t, amount, paid_prob=0.3, labels=labels)

    def _emit_orphan_claims(self) -> None:
        n = round(self.cfg.policies * self.cfg.unknown_policy_rate)
        auto = PRODUCTS[0]
        for i in range(1, n + 1):
            t = self._between(self.cfg.start, self.horizon_end)
            amount = self._non_round(money(min(self.rng.lognormvariate(auto.amount_mu, 0.5), 4000)))
            rec = self._claim_rec(
                "claim_opened", t, f"POL-X{i:05d}", f"CLM-X{i:05d}", amount, "collision"
            )
            self._add(rec, ("fraud:unknown_policy",), ("claim_outside_policy_period",))

    def _close(
        self,
        policy_id: str,
        claim_id: str,
        t: datetime,
        amount: Decimal,
        paid_prob: float,
        labels: tuple[str, ...] = (),
    ) -> None:
        t_close = t + timedelta(days=self.rng.uniform(2, 45))
        if t_close >= self.horizon_end:
            return  # claim still open at the end of the simulation
        if self.rng.random() < paid_prob:
            rec = self._claim_rec("claim_paid", t_close, policy_id, claim_id, amount)
        else:
            rec = self._claim_rec("claim_rejected", t_close, policy_id, claim_id, None)
        self._add(rec, labels)

    # ----------------------------------------------------------------- helpers
    def _cap(self, p: _Policy, t: datetime) -> Decimal:
        return money(p.coverage_at(t) * Decimal("0.8"))

    def _legit_amount(self, p: _Policy, t: datetime) -> Decimal:
        raw = self.rng.lognormvariate(p.product.amount_mu, p.product.amount_sigma)
        return self._non_round(min(max(money(raw), Decimal(50)), self._cap(p, t)))

    @staticmethod
    def _non_round(amount: Decimal) -> Decimal:
        """Legit amounts must never look like the round-amount fraud pattern."""
        return amount - Decimal("0.37") if amount % ROUND_MULTIPLE == 0 else amount

    def _poisson(self, lam: float) -> int:
        limit, k, prod = math.exp(-lam), 0, self.rng.random()
        while prod > limit:
            k += 1
            prod *= self.rng.random()
        return k

    def _at(self, day: date) -> datetime:
        hh, mm, ss = self.rng.randint(7, 22), self.rng.randint(0, 59), self.rng.randint(0, 59)
        return datetime.combine(day, time(hh, mm, ss), tzinfo=UTC)

    def _between(self, lo: datetime, hi: datetime) -> datetime:
        seconds = int((hi - lo).total_seconds())
        return lo + timedelta(seconds=self.rng.randint(0, max(seconds - 1, 0)))

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _claim_id(self, p: _Policy) -> str:
        p.claim_seq += 1
        return f"CLM-{p.policy_id[4:]}-{p.claim_seq:03d}"

    def _policy_rec(
        self, et: str, t: datetime, p: _Policy, coverage: Decimal, premium: Decimal
    ) -> dict[str, Any]:
        return policy_record(
            self._uuid(), et, t, p.policy_id,
            product=p.product.name, province=p.province, coverage_limit=coverage,
            annual_premium=premium, start_date=p.start, end_date=p.end,
        )  # fmt: skip

    def _claim_rec(
        self,
        et: str,
        t: datetime,
        policy_id: str,
        claim_id: str,
        amount: Decimal | None,
        cause: str | None = None,
    ) -> dict[str, Any]:
        return claim_record(
            self._uuid(), et, t, policy_id, claim_id=claim_id, amount=amount, cause=cause
        )

    def _add(
        self,
        record: dict[str, Any],
        labels: tuple[str, ...] = (),
        expected: tuple[str, ...] = (),
    ) -> None:
        # Whole seconds: the wire type is timestamp-millis, and ground truth must equal what
        # consumers decode (sub-ms precision would be silently truncated in Kafka).
        record["event_time"] = record["event_time"].replace(microsecond=0)
        self._events.append(LabeledEvent(record, labels, expected))
