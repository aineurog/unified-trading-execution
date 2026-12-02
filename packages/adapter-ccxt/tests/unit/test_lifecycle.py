"""Lifecycle and configuration tests for the CCXT adapter.

The vendor SDK factory is replaced with a recording fake so every assertion is
deterministic and no network call is made.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.rate_limits import RateLimitProvenance
from unified_trading_execution.errors import PlatformConnectionError
from unified_trading_execution.events import ConnectionStateEvent, EventBus


class FakeExchange:
    """Stand in for a ccxt.async_support exchange instance."""

    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rate_limit_ms = 1500
    load_markets_error: BaseException | None = None
    close_error: BaseException | None = None
    load_markets_gate: asyncio.Event | None = None

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.urls = dict(type(self).urls)
        self.rateLimit = type(self).rate_limit_ms
        self.calls: list[tuple[str, Any]] = []
        self.markets_loaded = False
        self.closed = False

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.calls.append(("sandbox", enabled))

    def enable_demo_trading(self, enabled: bool) -> None:
        self.calls.append(("demo", enabled))

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))
        gate = type(self).load_markets_gate
        if gate is not None:
            await gate.wait()
        if type(self).load_markets_error is not None:
            raise type(self).load_markets_error
        self.markets_loaded = True

    async def close(self) -> None:
        self.closed = True
        if type(self).close_error is not None:
            raise type(self).close_error


class RecordingFactory:
    """Record every exchange instance the adapter constructs."""

    def __init__(self) -> None:
        self.instances: list[FakeExchange] = []
        self.failure: BaseException | None = None

    def __call__(self, parameters: Mapping[str, Any]) -> FakeExchange:
        if self.failure is not None:
            raise self.failure
        instance = FakeExchange(parameters)
        self.instances.append(instance)
        return instance


def _profile(
    *,
    market_type: CcxtMarketType = CcxtMarketType.SPOT,
    subtype: str | None = None,
    environment: CcxtEnvironment = CcxtEnvironment.LIVE,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
) -> ProfileCertification:
    return ProfileCertification(
        key=ExchangeProfileKey("kraken", market_type, subtype, environment),
        status=status,
    )


TEST_REGISTRY = CcxtProfileRegistry(
    (
        _profile(),
        _profile(environment=CcxtEnvironment.SANDBOX),
        _profile(environment=CcxtEnvironment.DEMO),
        _profile(market_type=CcxtMarketType.SWAP, subtype="linear"),
    )
)


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "kraken", recording)
    return recording


@pytest.fixture
def bus() -> EventBus:
    return EventBus()


@pytest.fixture
def events(bus: EventBus) -> list[ConnectionStateEvent]:
    captured: list[ConnectionStateEvent] = []
    bus.subscribe(ConnectionStateEvent, captured.append)
    return captured


def make_adapter(
    config: CcxtConfig | None = None,
    *,
    bus: EventBus | None = None,
) -> CcxtAdapter:
    return CcxtAdapter(
        config if config is not None else CcxtConfig("kraken"),
        event_bus=bus,
        profile_registry=TEST_REGISTRY,
    )


class TestConnect:
    async def test_connect_builds_async_client_with_market_defaults(
        self, factory: RecordingFactory, events: list[ConnectionStateEvent]
    ) -> None:
        adapter = make_adapter()

        await adapter.connect()

        assert len(factory.instances) == 1
        instance = factory.instances[0]
        assert instance.parameters["enableRateLimit"] is True
        assert instance.parameters["timeout"] == 30_000.0
        options = instance.parameters["options"]
        assert options["defaultType"] == "spot"
        assert "defaultSubType" not in options
        assert "apiKey" not in instance.parameters
        assert "secret" not in instance.parameters
        assert instance.markets_loaded
        assert adapter.is_connected

    async def test_connect_uses_the_async_support_module(
        self, factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import ccxt

        def unexpected(_parameters: Mapping[str, Any]) -> None:
            raise AssertionError("the synchronous CCXT client must not be used")

        monkeypatch.setattr(ccxt, "kraken", unexpected)
        adapter = make_adapter()

        await adapter.connect()

        assert len(factory.instances) == 1

    async def test_connect_maps_subtype_to_default_sub_type(
        self, factory: RecordingFactory
    ) -> None:
        config = CcxtConfig("kraken", market_type=CcxtMarketType.SWAP, subtype="linear")
        adapter = make_adapter(config)

        await adapter.connect()

        options = factory.instances[0].parameters["options"]
        assert options["defaultType"] == "swap"
        assert options["defaultSubType"] == "linear"

    async def test_connect_passes_credentials_only_when_present(
        self, factory: RecordingFactory
    ) -> None:
        config = CcxtConfig("kraken", api_key="key-1", api_secret="secret-1", password="pw-1")
        adapter = make_adapter(config)

        await adapter.connect()

        parameters = factory.instances[0].parameters
        assert parameters["apiKey"] == "key-1"
        assert parameters["secret"] == "secret-1"
        assert parameters["password"] == "pw-1"

    async def test_connect_publishes_connected_event(
        self, bus: EventBus, events: list[ConnectionStateEvent]
    ) -> None:
        adapter = make_adapter(bus=bus)

        await adapter.connect()

        assert len(events) == 1
        assert events[0].connected is True
        assert events[0].adapter_name == "ccxt"
        assert events[0].account_id == "kraken-spot-public"
        assert events[0].correlation_id is None

    async def test_connect_is_idempotent(
        self,
        factory: RecordingFactory,
        bus: EventBus,
        events: list[ConnectionStateEvent],
    ) -> None:
        adapter = make_adapter(bus=bus)

        await adapter.connect()
        await adapter.connect()

        assert len(factory.instances) == 1
        assert len(events) == 1

    async def test_connect_seeds_rate_limit_tracker_from_client(
        self, factory: RecordingFactory
    ) -> None:
        adapter = make_adapter()

        before = await adapter.get_rate_limits()
        assert before.interval_seconds == 1.0

        await adapter.connect()

        after = await adapter.get_rate_limits()
        assert after.interval_seconds == 1.5
        assert after.remaining == 1
        assert adapter._rate_limit_tracker.provenance is RateLimitProvenance.ESTIMATED

    async def test_connect_failure_raises_typed_error(self, factory: RecordingFactory) -> None:
        factory.failure = RuntimeError("boom")
        adapter = make_adapter()

        with pytest.raises(PlatformConnectionError, match="RuntimeError"):
            await adapter.connect()

        assert not adapter.is_connected


class TestEnvironmentSelection:
    async def test_sandbox_mode_is_applied_before_market_load(
        self, factory: RecordingFactory
    ) -> None:
        adapter = make_adapter(CcxtConfig("kraken", environment=CcxtEnvironment.SANDBOX))

        await adapter.connect()

        assert factory.instances[0].calls == [
            ("sandbox", True),
            ("load_markets", None),
        ]

    async def test_demo_mode_uses_demo_trading(
        self, factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            FakeExchange,
            "urls",
            {"api": "https://api.example", "demo": "https://demo.example"},
        )
        adapter = make_adapter(CcxtConfig("kraken", environment=CcxtEnvironment.DEMO))

        await adapter.connect()

        assert factory.instances[0].calls == [
            ("demo", True),
            ("load_markets", None),
        ]

    async def test_missing_sandbox_environment_fails_closed(
        self, factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FakeExchange, "urls", {"api": "https://api.example"})
        adapter = make_adapter(CcxtConfig("kraken", environment=CcxtEnvironment.SANDBOX))

        with pytest.raises(PlatformConnectionError, match="sandbox environment"):
            await adapter.connect()

        assert factory.instances[0].closed
        assert factory.instances[0].calls == []
        assert not adapter.is_connected

    async def test_live_environment_applies_no_mode(self, factory: RecordingFactory) -> None:
        adapter = make_adapter()

        await adapter.connect()

        assert factory.instances[0].calls == [("load_markets", None)]


OKX_REGISTRY = CcxtProfileRegistry(
    tuple(
        ProfileCertification(
            key=ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", environment),
            status=CertificationStatus.MOCK_TESTED,
        )
        for environment in (
            CcxtEnvironment.LIVE,
            CcxtEnvironment.SANDBOX,
            CcxtEnvironment.DEMO,
        )
    )
)


@pytest.fixture
def okx_factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "okx", recording)
    return recording


def make_okx_adapter(
    config: CcxtConfig | None = None,
    *,
    bus: EventBus | None = None,
) -> CcxtAdapter:
    default = CcxtConfig(
        "okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
    )
    return CcxtAdapter(
        config if config is not None else default,
        event_bus=bus,
        profile_registry=OKX_REGISTRY,
    )


class TestOkxEnvironment:
    async def test_demo_uses_simulated_trading_mode_without_a_demo_url(
        self, okx_factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FakeExchange, "urls", {"api": "https://api.example"})
        adapter = make_okx_adapter()

        await adapter.connect()

        assert okx_factory.instances[0].calls == [
            ("sandbox", True),
            ("load_markets", None),
        ]
        assert adapter.is_connected

    async def test_sandbox_environment_fails_closed(self, okx_factory: RecordingFactory) -> None:
        adapter = make_okx_adapter(
            CcxtConfig(
                "okx",
                market_type=CcxtMarketType.SWAP,
                subtype="linear",
                environment=CcxtEnvironment.SANDBOX,
            )
        )

        with pytest.raises(PlatformConnectionError, match="only a demo environment"):
            await adapter.connect()

        assert okx_factory.instances[0].closed
        assert okx_factory.instances[0].calls == []
        assert not adapter.is_connected

    async def test_live_environment_applies_no_mode(self, okx_factory: RecordingFactory) -> None:
        adapter = make_okx_adapter(
            CcxtConfig(
                "okx",
                market_type=CcxtMarketType.SWAP,
                subtype="linear",
                environment=CcxtEnvironment.LIVE,
            )
        )

        await adapter.connect()

        assert okx_factory.instances[0].calls == [("load_markets", None)]

    async def test_swap_defaults_are_applied(self, okx_factory: RecordingFactory) -> None:
        adapter = make_okx_adapter()

        await adapter.connect()

        options = okx_factory.instances[0].parameters["options"]
        assert options["defaultType"] == "swap"
        assert options["defaultSubType"] == "linear"

    async def test_account_label_names_the_demo_profile(
        self, okx_factory: RecordingFactory
    ) -> None:
        adapter = make_okx_adapter()

        assert adapter.account_id == "okx-swap-linear-demo-public"


class TestConnectCleanup:
    async def test_market_load_failure_closes_client_and_keeps_retry_clean(
        self, factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(FakeExchange, "load_markets_error", RuntimeError("boom"))
        adapter = make_adapter()

        with pytest.raises(PlatformConnectionError, match="RuntimeError"):
            await adapter.connect()

        assert factory.instances[0].closed
        assert not adapter.is_connected

        monkeypatch.setattr(FakeExchange, "load_markets_error", None)
        await adapter.connect()

        assert len(factory.instances) == 2
        assert adapter.is_connected

    async def test_cancelled_connect_closes_client(
        self, factory: RecordingFactory, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate = asyncio.Event()
        monkeypatch.setattr(FakeExchange, "load_markets_gate", gate)
        adapter = make_adapter()

        task = asyncio.create_task(adapter.connect())
        while not factory.instances or not factory.instances[0].calls:
            await asyncio.sleep(0)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert factory.instances[0].closed
        assert not adapter.is_connected


class TestDisconnect:
    async def test_disconnect_closes_client_and_publishes(
        self,
        factory: RecordingFactory,
        bus: EventBus,
        events: list[ConnectionStateEvent],
    ) -> None:
        adapter = make_adapter(bus=bus)
        await adapter.connect()

        await adapter.disconnect()

        assert factory.instances[0].closed
        assert not adapter.is_connected
        assert [event.connected for event in events] == [True, False]

    async def test_disconnect_without_connection_is_a_noop(
        self, factory: RecordingFactory, events: list[ConnectionStateEvent]
    ) -> None:
        adapter = make_adapter()

        await adapter.disconnect()

        assert factory.instances == []
        assert events == []

    async def test_disconnect_resets_rate_limit_view(self, factory: RecordingFactory) -> None:
        adapter = make_adapter()
        await adapter.connect()
        await adapter.disconnect()

        snapshot = await adapter.get_rate_limits()
        assert snapshot.interval_seconds == 1.0
        assert adapter._rate_limit_tracker.provenance is RateLimitProvenance.OPAQUE

    async def test_disconnect_close_failure_keeps_client_for_retry(
        self,
        factory: RecordingFactory,
        monkeypatch: pytest.MonkeyPatch,
        bus: EventBus,
        events: list[ConnectionStateEvent],
    ) -> None:
        monkeypatch.setattr(FakeExchange, "close_error", RuntimeError("close failed"))
        adapter = make_adapter(bus=bus)
        await adapter.connect()

        with pytest.raises(PlatformConnectionError, match="RuntimeError"):
            await adapter.disconnect()

        assert not adapter.is_connected
        assert [event.connected for event in events] == [True, False]

        monkeypatch.setattr(FakeExchange, "close_error", None)
        await adapter.disconnect()

        assert factory.instances[0].closed
        assert [event.connected for event in events] == [True, False]

    async def test_unclosed_client_blocks_reconnect(
        self,
        factory: RecordingFactory,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(FakeExchange, "close_error", RuntimeError("close failed"))
        adapter = make_adapter()
        await adapter.connect()
        with pytest.raises(PlatformConnectionError):
            await adapter.disconnect()

        with pytest.raises(PlatformConnectionError, match="unclosed client"):
            await adapter.connect()

    async def test_reconnect_after_disconnect_builds_a_new_client(
        self, factory: RecordingFactory
    ) -> None:
        adapter = make_adapter()
        await adapter.connect()
        await adapter.disconnect()
        await adapter.connect()

        assert len(factory.instances) == 2
        assert factory.instances[1].markets_loaded
        assert adapter.is_connected


class TestConfiguration:
    def test_repr_redacts_credentials(self) -> None:
        config = CcxtConfig(
            "kraken",
            api_key="KEY-MATERIAL",
            api_secret="SECRET-MATERIAL",
            password="PASSWORD-MATERIAL",
            options={"some": "option"},
        )

        rendered = repr(config)

        assert "KEY-MATERIAL" not in rendered
        assert "SECRET-MATERIAL" not in rendered
        assert "PASSWORD-MATERIAL" not in rendered
        assert "some" not in rendered

    def test_adapter_repr_redacts_credentials(self) -> None:
        adapter = make_adapter(
            CcxtConfig("kraken", api_key="KEY-MATERIAL", api_secret="SECRET-MATERIAL")
        )

        rendered = repr(adapter)

        assert "KEY-MATERIAL" not in rendered
        assert "SECRET-MATERIAL" not in rendered

    def test_half_credential_pair_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="both api_key and api_secret"):
            CcxtConfig("kraken", api_key="only-key")

        with pytest.raises(ValueError, match="both api_key and api_secret"):
            CcxtConfig("kraken", api_secret="only-secret")

    def test_password_without_credentials_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="password"):
            CcxtConfig("kraken", password="pw")

    def test_non_positive_timeout_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="timeout_ms"):
            CcxtConfig("kraken", timeout_ms=0)

    def test_options_cannot_override_market_selection(self) -> None:
        with pytest.raises(ValueError, match="defaultType"):
            CcxtConfig("kraken", options={"defaultType": "swap"})

        with pytest.raises(ValueError, match="defaultSubType"):
            CcxtConfig("kraken", options={"defaultSubType": "linear"})

    def test_blank_optional_fields_become_none(self) -> None:
        config = CcxtConfig(
            "kraken",
            account_mode="  ",
            region="",
            account_id="   ",
        )

        assert config.account_mode is None
        assert config.region is None
        assert config.account_id is None

    def test_account_label_names_profile_and_key_fingerprint(self) -> None:
        public = make_adapter()
        private = make_adapter(CcxtConfig("kraken", api_key="key-1", api_secret="secret-1"))

        assert public.account_id == "kraken-spot-public"
        assert private.account_id.startswith("kraken-spot-")
        assert private.account_id != public.account_id
        assert "key-1" not in private.account_id

    def test_configured_account_id_wins(self) -> None:
        adapter = make_adapter(CcxtConfig("kraken", account_id="my-account"))

        assert adapter.account_id == "my-account"

    async def test_resolve_account_id_defaults_to_the_label(self) -> None:
        adapter = make_adapter(CcxtConfig("kraken", account_id="my-account"))

        assert await adapter.resolve_account_id() == "my-account"
