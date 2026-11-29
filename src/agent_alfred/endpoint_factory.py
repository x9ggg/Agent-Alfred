"""Table-driven assembly of the two supported wire codecs."""

from dataclasses import replace
from types import SimpleNamespace

from agent_alfred.endpoint_resolution import EndpointRegistry
from agent_alfred.endpoints import ModelRoute, resolve_model
from agent_alfred.model import EndpointUnconfigured, ModelRef, ModelUnsupported
from agent_alfred.request_headers import opencode_headers
from agent_alfred.resource_rollback import ConstructionOwner, ResumableRollback
from agent_alfred.retry import RetryPolicy, SystemSleeper
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.stream_fallback import StreamFallback
from agent_alfred.support_overrides import SupportOverrides


class _RouteClient:
    """Keep the table's exact relative path while the SDK owns HTTP and SSE."""

    def __init__(
        self, sdk, route, response_type, stream_type, *, owns_http, install_boundary,
    ):
        self._sdk = sdk
        self._route = route
        self._response_type = response_type
        self._stream_type = stream_type
        install_boundary(sdk)
        self._close_owner = ResumableRollback()
        if owns_http:
            self._close_owner.own(sdk)
            # HTTPClient.close marks itself closed before closing transports.
            # Retain their retryable progress independently of that SDK state.
            http = sdk._client
            self._close_owner.own(http._transport)
            for transport in http._mounts.values():
                if transport is not None:
                    self._close_owner.own(transport)
        self.messages = self
        self.chat = SimpleNamespace(completions=self)

    def close(self):
        self._close_owner.close()

    def create(self, **kwargs):
        timeout = kwargs.pop("timeout", None)
        headers = kwargs.pop("extra_headers", None)
        options = {}
        if timeout is not None:
            options["timeout"] = timeout
        if headers is not None:
            options["headers"] = headers
        streaming = kwargs.get("stream", False)
        return self._sdk.post(
            self._route.path,
            body=kwargs,
            cast_to=self._response_type,
            options=options,
            stream=streaming,
            stream_cls=self._stream_type,
        )


class EndpointClientFactory:
    def __init__(
        self, *, clock, endpoints=None, support_overrides=None, http_client=None,
        max_retries=1,
    ):
        self._clock = clock
        self.endpoint_registry = EndpointRegistry(endpoints)
        self._endpoints = self.endpoint_registry.rows()
        self.support_overrides = support_overrides or SupportOverrides()
        self._http_client = http_client
        self._max_retries = max_retries
        self._pool = VersionedTransportPool(
            self._build_transport, close=lambda client: client.close(),
            build_owned=self._build_transport,
        )

    @property
    def transport_pool(self):
        return self._pool

    def catalog_prices(self):
        from agent_alfred.catalog import CatalogPriceBook

        return CatalogPriceBook(self._pool)

    def invalidate_endpoint(self, endpoint_id: str) -> None:
        self._pool.discard(endpoint_id)

    def invalidate_all(self) -> None:
        self._pool.discard_all()

    def close(self) -> None:
        self._pool.close()

    def _route(self, snapshot):
        binding = snapshot.primary_binding
        if binding is None or binding.endpoint_id != snapshot.endpoint_id:
            raise EndpointUnconfigured("endpoint_unconfigured")
        if not binding.configured:
            raise EndpointUnconfigured("endpoint_unconfigured")
        endpoint = binding.endpoint
        support = resolve_model(
            snapshot.endpoint_id,
            snapshot.model_id,
            wire_style_override=snapshot.wire_style,
            endpoints=(endpoint,),
            overrides=self.support_overrides,
            effective_generation=binding.effective_generation,
        )
        if support.support == "unsupported" or support.wire_style not in (
            "openai",
            "anthropic",
        ):
            raise ModelUnsupported("model_unsupported")
        route = endpoint.models.get(snapshot.model_id)
        if route is None or route.style != snapshot.wire_style:
            route = ModelRoute(
                snapshot.wire_style,
                {
                    "openai": "/chat/completions",
                    "anthropic": "/messages",
                }[snapshot.wire_style],
            )
        return endpoint, route

    def _build_transport(self, snapshot, *, _rollback=None):
        from agent_alfred.attempt_io import install_http_boundary

        endpoint, route = self._route(snapshot)
        custom = snapshot.primary_binding.origin == "custom"
        owner = ConstructionOwner(_rollback)
        options = dict(
            base_url=endpoint.base_url,
            # An explicit SDK-only sentinel prevents credential discovery.
            # The final custom HTTP boundary removes it for none auth.
            api_key=snapshot.primary_binding.api_key or "alfred-no-auth",
            max_retries=0,
        )
        if custom:
            from agent_alfred.custom_http import custom_http_client

            try:
                options["http_client"] = custom_http_client(
                    snapshot.primary_binding, style=route.style, path=route.path,
                    rollback=owner.rollback,
                    mock_transport=None if self._http_client is None
                    else self._http_client._transport,
                )
            except BaseException as failure:
                owner.fail(failure)
        elif self._http_client is not None:
            options["http_client"] = self._http_client
        if route.style == "openai":
            from openai import OpenAI, Stream
            from openai.types.chat import ChatCompletion, ChatCompletionChunk

            class TerminalStream(Stream[ChatCompletionChunk]):
                # openai 3.3.1 consumes [DONE] internally. Observe the SDK's
                # decoded SSE boundary without duplicating its byte parser.
                completed = False

                def _iter_events(self):
                    for event in super()._iter_events():
                        if event.data == "[DONE]":
                            self.completed = True
                        yield event

            sdk_type, response_type = OpenAI, ChatCompletion
            stream_type = TerminalStream
            if custom:
                options.update(admin_api_key="", organization="", project="",
                               webhook_secret="")
        else:
            from anthropic import Anthropic, Stream
            from anthropic.types import Message, RawMessageStreamEvent

            sdk_type, response_type = Anthropic, Message
            stream_type = Stream[RawMessageStreamEvent]
            options["auth_token"] = None
        try:
            owns_http = custom or self._http_client is None
            if custom:
                # Own the SDK shell before __init__ can fail after accepting
                # the pre-owned HTTP client. Its close is borrowed here; the
                # HTTP client and transport remain independently retryable.
                sdk = sdk_type.__new__(sdk_type)
                owner.rollback.own(
                    sdk, lambda: sdk.close() if hasattr(sdk, "_client") else None
                )
                sdk.__init__(**options)
                # Both pinned SDKs merge *_CUSTOM_HEADERS even with an
                # explicit key. Clear that input before any request builds.
                sdk._custom_headers = {}
            else:
                sdk = sdk_type.__new__(sdk_type)
                if owns_http:
                    owner.rollback.own(
                        sdk, lambda: sdk.close() if hasattr(sdk, "_client") else None
                    )
                sdk.__init__(**options)
            client = _RouteClient(
                sdk,
                route,
                response_type,
                stream_type,
                owns_http=owns_http,
                install_boundary=install_http_boundary,
            )
            http = options.get("http_client")
            owner.publish(
                client,
                parts=(
                    (sdk, http, http._transport)
                    if custom
                    else ((sdk,) if owns_http else ())
                ),
            )
            return client
        except BaseException as failure:
            owner.fail(failure)

    def create(self, snapshot):
        if snapshot.primary_binding is None:
            # Compatibility for callers supplying a manually built snapshot.
            # Freeze once at factory creation; transport construction never
            # performs another lookup against mutable current definitions.
            endpoint = next(
                (row for row in self.endpoint_registry.rows()
                 if row.endpoint_id == snapshot.endpoint_id), None,
            )
            if endpoint is None:
                raise EndpointUnconfigured("endpoint_unconfigured")
            snapshot = replace(snapshot, primary_binding=self.endpoint_registry.resolve(
                snapshot.endpoint_id, {endpoint.api_key_env: snapshot.api_key}
                if snapshot.api_key is not None else {},
            ))
        if snapshot.primary_binding.api_key != snapshot.api_key:
            raise EndpointUnconfigured("endpoint_unconfigured")
        endpoint, route = self._route(snapshot)
        if route.style == "openai":
            from agent_alfred.openai_compatible import OpenAICompatibleAdapter

            adapter = OpenAICompatibleAdapter
        else:
            from agent_alfred.anthropic_native import AnthropicAdapter

            adapter = AnthropicAdapter
        request_headers = opencode_headers(endpoint, route)
        transport = self._pool.client_for(snapshot)
        model = ModelRef(snapshot.endpoint_id, snapshot.model_id)
        return RetryPolicy(
            StreamFallback(
                adapter(
                    client=transport, model=model, stream=True,
                    request_headers=request_headers,
                ),
                nonstream=adapter(
                    client=transport, model=model, stream=False,
                    request_headers=request_headers,
                ),
                clock=self._clock,
                stream=snapshot.stream,
                stream_fallback=snapshot.stream_fallback,
                per_attempt_timeout_s=snapshot.per_attempt_timeout_s,
            ),
            clock=self._clock,
            sleeper=SystemSleeper(),
            max_retries=self._max_retries,
        )
