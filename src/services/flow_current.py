"""Current flow.google.com RPC implementation.

The public Flow web application exposes protobuf messages through Google
batchexecute.  This mixin overrides every runtime path that previously called
the retired Labs tRPC and AI Sandbox REST endpoints.
"""

import base64
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

from ..core.logger import debug_logger
from .browser_cookie_utils import validate_flow_cookie_storage

# 视频提交被 PUBLIC_ERROR_UNUSUAL_ACTIVITY 拒绝时，同账号最多再重试的次数；
# 之后交给上层切换账号（同账号同 IP 立刻重试大概率仍被风控）。
UNUSUAL_ACTIVITY_SAME_TOKEN_RETRIES = 1

def _safe_updated_flow_cookies(owner, original) -> str:
    """读取 Cookie 最新快照，缺失实现时安全降级。

    旧版/自定义 flow_frontend 覆盖可能没有 get_updated_flow_cookies，
    直接调用会抛 AttributeError（历史报错：
    'FlowClient' object has no attribute 'get_updated_flow_cookies'）。
    """
    getter = getattr(owner, "get_updated_flow_cookies", None)
    if getter is None:
        return str(original or "").strip()
    try:
        return getter(original)
    except Exception:
        return str(original or "").strip()


class CurrentFlowClientMixin:
    FRONTEND_ACCESS_TOKEN = "flow-frontend-cookie"
    CURRENT_IMAGE_MODELS = frozenset(
        {
            "BELUGA",
            "BELUGA_VERTEX",
            "BELUGA_THINKING_LOW",
            "BELUGA_THINKING_MED",
            "BELUGA_THINKING_HIGH",
            "HARBOR_SEAL",
            "GEM_PIX_2",
            "GEM_PIX_PRO_VERTEX",
            "PAPER_VOLCANO",
            "PAPER_VOLCANO_VERTEX",
        }
    )
    PAYGATE_TIER_ENUM_MAP = {
        1: "PAYGATE_TIER_ONE",
        2: "PAYGATE_TIER_TWO",
        3: "PAYGATE_TIER_NOT_PAID",
        4: "PAYGATE_TIER_UNSUBSCRIBED_WITH_CREDITS",
        5: "PAYGATE_TIER_ZERO",
        6: "PAYGATE_TIER_EXEMPT",
        7: "PAYGATE_TIER_GEMNOVA",
        8: "PAYGATE_TIER_TIER1P5",
    }

    def _get_runtime_config(self):
        raise NotImplementedError

    async def _frontend_cookie(
        self,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> str:
        return await self._resolve_flow_frontend_cookie_header(
            google_cookies=google_cookies,
            token_id=token_id,
        )

    @staticmethod
    def _normalize_media_name(media_name: str) -> str:
        normalized = str(media_name or "").strip().rstrip("/")
        if "/" in normalized:
            normalized = normalized.rsplit("/", 1)[-1]
        return normalized

    @classmethod
    def _find_uuid_value(
        cls,
        value: Any,
        excluded: Optional[set[str]] = None,
    ) -> str:
        excluded = excluded or set()
        if isinstance(value, str):
            for candidate in re.findall(
                r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                value,
                re.IGNORECASE,
            ):
                if candidate.lower() not in {item.lower() for item in excluded}:
                    return candidate
            return ""
        if isinstance(value, list):
            for item in value:
                candidate = cls._find_uuid_value(item, excluded)
                if candidate:
                    return candidate
        elif isinstance(value, dict):
            for item in value.values():
                candidate = cls._find_uuid_value(item, excluded)
                if candidate:
                    return candidate
        return ""

    @classmethod
    def _find_media_url(cls, payload: Any) -> str:
        return cls._find_flow_content_url(
            payload, "video"
        ) or cls._find_flow_content_url(payload, "image")

    @classmethod
    def _find_encoded_media(cls, payload: Any) -> str:
        if isinstance(payload, str):
            if payload.startswith("https://"):
                return ""
            if len(payload) >= 512 and re.fullmatch(r"[A-Za-z0-9+/=_-]+", payload):
                return payload
            return ""
        if isinstance(payload, list):
            for item in payload:
                encoded = cls._find_encoded_media(item)
                if encoded:
                    return encoded
        elif isinstance(payload, dict):
            for item in payload.values():
                encoded = cls._find_encoded_media(item)
                if encoded:
                    return encoded
        return ""

    async def _current_rpc(
        self,
        *,
        rpc_id: str,
        argument: List[Any],
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
        project_id: Optional[str] = None,
        source_path: Optional[str] = None,
        timeout: Optional[int] = None,
    ) -> Any:
        cookie_storage = await self._resolve_flow_frontend_cookie_storage(
            google_cookies=google_cookies,
            token_id=token_id,
        )
        return await self._call_flow_frontend_rpc(
            rpc_id=rpc_id,
            argument=argument,
            cookie_header="",
            timeout=timeout or self._get_control_plane_timeout(),
            project_id=project_id,
            source_path=source_path,
            cookie_storage=cookie_storage,
        )

    async def st_to_at(
        self,
        st: str = "",
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> dict:
        if str(google_cookies or "").strip():
            validate_flow_cookie_storage(google_cookies)
        google_cookies = await self._resolve_flow_frontend_cookie_storage(
            google_cookies=google_cookies, token_id=token_id
        )
        credits = await self.get_credits(
            self.FRONTEND_ACCESS_TOKEN,
            google_cookies=google_cookies,
            token_id=token_id,
        )
        expires = datetime.now(timezone.utc) + timedelta(minutes=55)
        return {
            "access_token": self.FRONTEND_ACCESS_TOKEN,
            "expires": expires.isoformat().replace("+00:00", "Z"),
            "user": {},
            "credits": credits.get("credits", 0),
            "userPaygateTier": credits.get("userPaygateTier"),
            "google_cookies": _safe_updated_flow_cookies(self, google_cookies),
        }

    async def create_project(
        self,
        st: str,
        title: str,
        google_cookies: Optional[str] = None,
    ) -> str:
        payload = await self._current_rpc(
            rpc_id="jHPbke",
            argument=["projects/*", [None, [title]], [None, 22]],
            google_cookies=google_cookies,
            timeout=max(self._get_control_plane_timeout(), 20),
        )
        project_id = self._extract_flow_project_id(payload)
        if not project_id:
            raise RuntimeError("Flow frontend createProject response missing projectId")
        return project_id

    async def delete_project(
        self,
        st: str,
        project_id: str,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> None:
        await self._current_rpc(
            rpc_id="QI2zvc",
            argument=[project_id],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
        )

    async def get_credits(
        self,
        at: str = "",
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> dict:
        payload = await self._current_rpc(
            rpc_id="nzlxg",
            argument=[],
            google_cookies=google_cookies,
            token_id=token_id,
        )
        values = payload if isinstance(payload, list) else []
        credits = next(
            (
                int(value)
                for value in values
                if isinstance(value, (int, float)) and not isinstance(value, bool)
            ),
            0,
        )
        # Field 2 (values[1]) carries Flow's official userPaygateTier enum (s0a):
        # 1=PAYGATE_TIER_ONE (Pro), 2=PAYGATE_TIER_TWO (Ultra), 3=NOT_PAID, 5=Plus.
        tier_enum = (
            int(values[1])
            if len(values) > 1
            and isinstance(values[1], (int, float))
            and not isinstance(values[1], bool)
            else 0
        )
        paygate_tier = self.PAYGATE_TIER_ENUM_MAP.get(tier_enum)
        if not paygate_tier:
            paygate_tier = (
                "PAYGATE_TIER_ONE" if credits > 0 else "PAYGATE_TIER_NOT_PAID"
            )
        return {
            "credits": credits,
            "userPaygateTier": paygate_tier,
            "frontendRpc": "nzlxg",
        }

    async def get_flow_app_config(
        self,
        at: str = "",
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
        rpc_id: str = "HTrJv",
    ) -> Any:
        """Query Flow's live config RPCs: HTrJv (MODEL_CONFIG), cPZSdc (FLOW_APP_CONFIG), yBhWQ (MODEL_STATUSES)."""
        allowed = {"HTrJv", "cPZSdc", "yBhWQ"}
        target_rpc = rpc_id if rpc_id in allowed else "HTrJv"
        return await self._current_rpc(
            rpc_id=target_rpc,
            argument=[],
            google_cookies=google_cookies,
            token_id=token_id,
            timeout=max(self._get_control_plane_timeout(), 30),
        )

    @staticmethod
    def _extract_nb3_model_key_from_catalog(payload: Any) -> Optional[str]:
        """Parse HTrJv (MODEL_CONFIG) response to extract the active Nano Banana 3 (`paper_volcano`) usage key."""
        if not isinstance(payload, list) or not payload or not isinstance(payload[0], list):
            return None
        root = payload[0]
        image_families = root[5] if len(root) > 5 and isinstance(root[5], list) else []
        for fam in image_families:
            if not isinstance(fam, list):
                continue
            display_name = str(fam[0] or "").strip().lower() if len(fam) > 0 else ""
            family_id = str(fam[3] or "").strip().lower() if len(fam) > 3 else ""
            usages = fam[1] if len(fam) > 1 and isinstance(fam[1], list) else []
            if family_id == "paper_volcano" or "nano banana 3" in display_name:
                keys = [
                    str(u[0]).strip()
                    for u in usages
                    if isinstance(u, list) and len(u) > 0 and isinstance(u[0], str) and u[0].strip()
                ]
                if keys:
                    return keys[0]
        return None

    async def _resolve_live_nb3_model_key(
        self,
        *,
        fallback: str,
        google_cookies: Optional[str],
        token_id: Optional[int],
    ) -> str:
        cached = getattr(self, "_cached_nb3_model_key", None)
        if cached:
            return cached
        try:
            catalog = await self.get_flow_app_config(
                google_cookies=google_cookies,
                token_id=token_id,
                rpc_id="HTrJv",
            )
            discovered = self._extract_nb3_model_key_from_catalog(catalog)
            if discovered:
                debug_logger.log_info(
                    f"[FLOW] Discovered live Nano Banana 3 model key from HTrJv: {discovered}"
                )
                self._cached_nb3_model_key = discovered
                return discovered
        except Exception as exc:
            debug_logger.log_warning(
                f"[FLOW] Failed to query HTrJv for Nano Banana 3 model key ({exc}); using {fallback}"
            )
        return fallback

    async def get_media(
        self,
        at: str,
        media_name: str,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
        project_id: Optional[str] = None,
        operation_id: Optional[str] = None,
    ) -> dict:
        normalized_name = self._normalize_media_name(media_name)
        normalized_operation = self._normalize_media_name(operation_id or "")
        payload = await self._current_rpc(
            rpc_id="as29s",
            argument=[normalized_operation or normalized_name],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
            source_path=(
                f"/project/{project_id}/edit/{normalized_name}" if project_id else None
            ),
        )
        media_url = self._find_media_url(payload)
        project_id = (
            str(payload[1] or "")
            if isinstance(payload, list) and len(payload) > 1
            else ""
        )
        return {
            "name": normalized_name,
            "projectId": project_id,
            "video": {
                "fifeUrl": media_url,
                "generatedVideo": {"fifeUrl": media_url},
            },
            "image": {"generatedImage": {"fifeUrl": media_url}},
            "frontendRpc": "as29s",
        }

    async def get_media_url_redirect(
        self,
        st: str,
        media_name: str,
        media_url_type: str = "MEDIA_URL_TYPE_FULL_MEDIA",
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
        project_id: Optional[str] = None,
    ) -> Optional[str]:
        media = await self.get_media(
            self.FRONTEND_ACCESS_TOKEN,
            media_name,
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
        )
        return str((media.get("video") or {}).get("fifeUrl") or "").strip() or None

    async def delete_media(
        self,
        st: str,
        media_names: List[str],
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
        project_id: Optional[str] = None,
    ) -> None:
        names = [self._normalize_media_name(name) for name in media_names if name]
        if not names:
            return
        await self._current_rpc(
            rpc_id="cz8Z4b",
            argument=[names, None, project_id],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
        )

    async def upload_image(
        self,
        at: str,
        image_bytes: bytes,
        aspect_ratio: str = "IMAGE_ASPECT_RATIO_LANDSCAPE",
        project_id: Optional[str] = None,
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> str:
        normalized_project_id = str(project_id or "").strip()
        if not normalized_project_id:
            raise ValueError("Flow frontend image upload requires project_id")
        mime_type = self._detect_image_mime_type(image_bytes)
        extension = "png" if "png" in mime_type else "jpg"
        filename = f"flow2api_{uuid.uuid4().hex[:12]}.{extension}"
        recaptcha_token, browser_id = await self._get_recaptcha_token(
            normalized_project_id,
            action="UPLOAD_IMAGE",
            token_id=token_id,
            website_url=self._build_flow_frontend_project_page_url(
                normalized_project_id
            ),
        )
        if not recaptcha_token:
            raise RuntimeError("Failed to obtain reCAPTCHA token for image upload")
        try:
            context = self._frontend_project_context(
                normalized_project_id,
                recaptcha_token,
            )
            payload = await self._current_rpc(
                rpc_id="maseQ",
                argument=[
                    context,
                    base64.b64encode(image_bytes).decode("ascii"),
                    mime_type,
                    1,
                    None,
                    None,
                    None,
                    None,
                    filename,
                    None,
                    str(uuid.uuid4()).upper(),
                    str(uuid.uuid4()).upper(),
                ],
                google_cookies=google_cookies,
                token_id=token_id,
                project_id=normalized_project_id,
                timeout=max(self._get_control_plane_timeout(), 90),
            )
            media_url = self._find_flow_content_url(payload, "image")
            media_id = ""
            if media_url:
                match = re.search(r"/image/([0-9a-f-]{36})", media_url, re.I)
                media_id = match.group(1) if match else ""
            media_id = media_id or self._find_uuid_value(
                payload,
                excluded={normalized_project_id},
            )
            if not media_id:
                raise RuntimeError("Flow frontend upload response missing mediaId")
            return media_id
        finally:
            await self._notify_browser_captcha_request_finished(browser_id)

    async def generate_image(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_name: str,
        aspect_ratio: str,
        image_inputs: Optional[List[Dict]] = None,
        token_id: Optional[int] = None,
        token_image_concurrency: Optional[int] = None,
        progress_callback: Optional[Callable[[str, int], Awaitable[None]]] = None,
        google_cookies: Optional[str] = None,
        thinking_level: Optional[str] = None,
        image_resolution: Optional[str] = None,
    ) -> tuple[dict, str, Dict[str, Any]]:
        # Older internal callers may still use the retired Nano Banana 2 key.
        # Update it before submission; never retry an unavailable current model
        # with a retired upstream field.
        if model_name == "NARWHAL":
            model_name = "BELUGA"
        if model_name not in self.CURRENT_IMAGE_MODELS:
            raise ValueError(f"Unsupported Flow image model: {model_name}")
        await self._frontend_cookie(google_cookies, token_id)
        if model_name in {"PAPER_VOLCANO", "PAPER_VOLCANO_VERTEX"}:
            model_name = await self._resolve_live_nb3_model_key(
                fallback=model_name,
                google_cookies=google_cookies,
                token_id=token_id,
            )
        max_retries = max(1, int(self._get_runtime_config().flow_max_retries or 1))
        trace: Dict[str, Any] = {"max_retries": max_retries, "generation_attempts": []}
        last_error: Optional[Exception] = None
        cookie_storage = await self._resolve_flow_frontend_cookie_storage(
            google_cookies=google_cookies,
            token_id=token_id,
        )
        if not str(cookie_storage or "").strip():
            raise RuntimeError("Flow frontend generation requires Google session cookies")
        for retry_attempt in range(max_retries):
            started_at = time.time()
            browser_id = None
            submission_accepted = False
            attempt = {
                "attempt": retry_attempt + 1, "recaptcha_ok": False,
                "image_model_name": model_name,
            }
            try:
                if progress_callback:
                    await progress_callback("solving_image_captcha", 38)
                # The selected captcha provider supplies a token; the main
                # client always submits explicit model and generation parameters.
                token, browser_id = await self._get_recaptcha_token(
                    project_id,
                    action="IMAGE_GENERATION",
                    token_id=token_id,
                    website_url=self._build_flow_frontend_project_page_url(project_id),
                )
                attempt["recaptcha_ok"] = bool(token)
                if not token:
                    raise RuntimeError("Failed to obtain reCAPTCHA token")
                if progress_callback:
                    await progress_callback("submitting_image", 48)
                session_id = str(uuid.uuid4()).upper()
                payload = await self._current_rpc(
                    rpc_id="ogiZ0b",
                    argument=self._build_frontend_image_generation_argument(
                        project_id=project_id,
                        prompt=prompt,
                        model_name=model_name,
                        aspect_ratio=aspect_ratio,
                        recaptcha_token=token,
                        session_id=session_id,
                        image_inputs=image_inputs,
                        thinking_level=thinking_level,
                        image_resolution=image_resolution,
                    ),
                    google_cookies=google_cookies,
                    token_id=token_id,
                    project_id=project_id,
                    timeout=max(
                        self._get_runtime_config().flow_image_request_timeout, 90
                    ),
                )
                submission_accepted = True
                result = self._normalize_frontend_image_generation_response(payload)
                attempt["success"] = True
                attempt["duration_ms"] = int((time.time() - started_at) * 1000)
                trace["generation_attempts"].append(attempt)
                trace["final_success_attempt"] = retry_attempt + 1
                return result, session_id, trace
            except Exception as error:
                last_error = error
                attempt["success"] = False
                attempt["error"] = str(error)[:240]
                attempt["duration_ms"] = int((time.time() - started_at) * 1000)
                trace["generation_attempts"].append(attempt)
                if (
                    submission_accepted
                    or bool(getattr(error, "outcome_unknown", False))
                    or bool(getattr(error, "submission_uncertain", False))
                ):
                    raise
                retry_handler = getattr(
                    self, "_handle_retryable_generation_error", None
                )
                if retry_handler is not None:
                    should_retry = await retry_handler(
                        error,
                        retry_attempt,
                        max_retries,
                        browser_id,
                        project_id,
                        "Personal image generation",
                    )
                    if not should_retry:
                        raise
                if retry_attempt >= max_retries - 1:
                    raise
            finally:
                if isinstance(browser_id, str) and ":lease-" in browser_id:
                    await self._notify_browser_captcha_request_finished(
                        browser_id, success=submission_accepted,
                    )
                else:
                    await self._notify_browser_captcha_request_finished(browser_id)
        raise last_error or RuntimeError("Flow frontend image generation failed")

    async def upsample_image(
        self,
        at: str,
        project_id: str,
        media_id: str,
        target_resolution: str = "UPSAMPLE_IMAGE_RESOLUTION_4K",
        user_paygate_tier: str = "PAYGATE_TIER_NOT_PAID",
        session_id: Optional[str] = None,
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> str:
        # Each protected RPC uses the selected provider and its own action token.
        token, browser_id = await self._get_recaptcha_token(
            project_id,
            action="IMAGE_GENERATION",
            token_id=token_id,
            website_url=self._build_flow_frontend_project_page_url(project_id),
        )
        if not token:
            raise RuntimeError("Failed to obtain reCAPTCHA token for image upsample")
        try:
            # The page sends enum values (verified from flow.google.com frontend JS):
            # 1 = 2K, 2 = 4K, 3 = 8K (UPSAMPLE_IMAGE_RESOLUTION_E).
            upper_res = str(target_resolution).upper()
            if "8K" in upper_res or "RESOLUTION_E" in upper_res:
                resolution = 3
            elif "4K" in upper_res:
                resolution = 2
            else:
                resolution = 1
            payload = await self._current_rpc(
                rpc_id="SPrCad",
                argument=[
                    self._normalize_media_name(media_id),
                    resolution,
                    self._frontend_project_context(project_id, token),
                ],
                google_cookies=google_cookies,
                token_id=token_id,
                project_id=project_id,
                timeout=max(
                    int(self._get_runtime_config().upsample_timeout or 300), 90
                ),
            )
            return self._find_media_url(payload) or self._find_encoded_media(payload)
        finally:
            await self._notify_browser_captcha_request_finished(browser_id)

    async def decompose_image_layers(
        self,
        at: str,
        project_id: str,
        media_id: str,
        prompt: Optional[str] = None,
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        """Decompose an uploaded image into editable transparent RGBA layers via b7qELb."""
        await self._frontend_cookie(google_cookies, token_id)
        token, browser_id = await self._get_recaptcha_token(
            project_id,
            action="IMAGE_GENERATION",
            token_id=token_id,
            website_url=self._build_flow_frontend_project_page_url(project_id),
        )
        if not token:
            raise RuntimeError("Failed to obtain reCAPTCHA token for image layer decomposition")
        submission_accepted = False
        try:
            payload = await self._current_rpc(
                rpc_id="b7qELb",
                argument=self._build_frontend_decompose_layers_argument(
                    project_id=project_id,
                    media_id=self._normalize_media_name(media_id),
                    prompt=prompt,
                    recaptcha_token=token,
                ),
                google_cookies=google_cookies,
                token_id=token_id,
                project_id=project_id,
                timeout=max(
                    self._get_runtime_config().flow_image_request_timeout, 120
                ),
            )
            submission_accepted = True
            result = self._normalize_frontend_decompose_layers_response(
                payload, allow_unhydrated=True
            )
        finally:
            if isinstance(browser_id, str) and ":lease-" in browser_id:
                await self._notify_browser_captcha_request_finished(
                    browser_id, success=submission_accepted
                )
            else:
                await self._notify_browser_captcha_request_finished(browser_id)

        # Flow's b7qELb often returns _.LA media stubs without inline URLs;
        # mirror frontend nle() by hydrating each layer via as29s([mediaId, appletCtx]).
        applet_ctx = self._frontend_applet_context(self.FLOW_APPLET_SHARE_ID_IMAGE_LAYERS)
        hydrated_layers = []
        for layer in result["layers"]:
            url = str(layer.get("url") or "").strip()
            mid = str(layer.get("mediaId") or "").strip()
            if not url and mid:
                media_payload = await self._current_rpc(
                    rpc_id="as29s",
                    argument=[self._normalize_media_name(mid), applet_ctx],
                    google_cookies=google_cookies,
                    token_id=token_id,
                    project_id=project_id,
                    timeout=max(self._get_control_plane_timeout(), 60),
                )
                url = (
                    self._find_flow_content_url(media_payload, "image")
                    or self._find_any_https_url(media_payload)
                )
            if url:
                hydrated_layers.append({**layer, "url": url})
        if not hydrated_layers:
            raise RuntimeError(
                f"Flow decompose layers returned {len(result['layers'])} media IDs but as29s hydration found no URLs"
            )
        return {"layers": hydrated_layers, "frontendRpc": "b7qELb"}

    async def generate_svg_layers(
        self,
        at: str,
        project_id: str,
        prompt: str,
        aspect_ratio: Optional[str] = None,
        base_media_id: Optional[str] = None,
        reference_media_ids: Optional[List[str]] = None,
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        """Generate an editable layered SVG via Flow's NY6MHc RPC."""
        await self._frontend_cookie(google_cookies, token_id)
        token, browser_id = await self._get_recaptcha_token(
            project_id,
            action="IMAGE_GENERATION",
            token_id=token_id,
            website_url=self._build_flow_frontend_project_page_url(project_id),
        )
        if not token:
            raise RuntimeError("Failed to obtain reCAPTCHA token for layered SVG generation")
        submission_accepted = False
        try:
            payload = await self._current_rpc(
                rpc_id="NY6MHc",
                argument=self._build_frontend_svg_layers_argument(
                    project_id=project_id,
                    prompt=prompt,
                    aspect_ratio=aspect_ratio,
                    recaptcha_token=token,
                    base_media_id=self._normalize_media_name(base_media_id) if base_media_id else None,
                    reference_media_ids=[
                        self._normalize_media_name(mid)
                        for mid in (reference_media_ids or [])
                        if str(mid or "").strip()
                    ],
                ),
                google_cookies=google_cookies,
                token_id=token_id,
                project_id=project_id,
                timeout=max(
                    self._get_runtime_config().flow_image_request_timeout, 120
                ),
            )
            submission_accepted = True
            return self._normalize_frontend_svg_layers_response(payload, rpc_id="NY6MHc")
        finally:
            if isinstance(browser_id, str) and ":lease-" in browser_id:
                await self._notify_browser_captcha_request_finished(
                    browser_id, success=submission_accepted
                )
            else:
                await self._notify_browser_captcha_request_finished(browser_id)

    async def get_layered_svg(
        self,
        at: str,
        media_id: str,
        project_id: Optional[str] = None,
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        """Fetch an existing layered SVG by mediaId via Flow's IeYTke RPC."""
        payload = await self._current_rpc(
            rpc_id="IeYTke",
            argument=[self._normalize_media_name(media_id), None],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
            timeout=max(self._get_control_plane_timeout(), 60),
        )
        return self._normalize_frontend_svg_layers_response(payload, rpc_id="IeYTke")

    async def _current_generate_video(
        self,
        *,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        mode: str,
        token_id: Optional[int],
        token_video_concurrency: Optional[int],
        google_cookies: Optional[str],
        reference_media_ids: Optional[List[str]] = None,
        start_media_id: Optional[str] = None,
        end_media_id: Optional[str] = None,
        video_media_id: Optional[str] = None,
        resolution: Optional[str] = None,
    ) -> dict:
        await self._frontend_cookie(google_cookies, token_id)
        max_retries = max(1, int(self._get_runtime_config().flow_max_retries or 1))
        model_keys = [str(model_key or "").strip()]
        # Flow currently exposes both relaxed and standard short-duration keys.
        # Some Pro accounts return code=[5] for the relaxed key; retry the exact
        # same duration/mode without the suffix before repeating the same request.
        if "_relaxed" in model_keys[0]:
            model_keys.append(model_keys[0].replace("_relaxed", ""))
        attempt_budget = max(max_retries, len(model_keys))
        fallback_model_key: Optional[str] = None
        unusual_activity_hits = 0
        last_error: Optional[Exception] = None
        for retry_attempt in range(attempt_budget):
            browser_id = None
            request_model_key = fallback_model_key or model_keys[0]
            try:
                token, browser_id = await self._get_recaptcha_token(
                    project_id,
                    action="VIDEO_GENERATION",
                    token_id=token_id,
                    website_url=self._build_flow_frontend_project_page_url(project_id),
                )
                if not token:
                    raise RuntimeError("Failed to obtain reCAPTCHA token")
                rpc_id, argument = self._build_frontend_video_generation_argument(
                    project_id=project_id,
                    prompt=prompt,
                    model_key=request_model_key,
                    aspect_ratio=aspect_ratio,
                    recaptcha_token=token,
                    # Protocol requests use an independent session id instead of
                    # a native StreamChat session.
                    session_id=str(uuid.uuid4()).upper(),
                    mode=mode,
                    reference_media_ids=reference_media_ids,
                    start_media_id=start_media_id,
                    end_media_id=end_media_id,
                    video_media_id=video_media_id,
                    resolution=resolution,
                )
                payload = await self._current_rpc(
                    rpc_id=rpc_id,
                    argument=argument,
                    google_cookies=google_cookies,
                    token_id=token_id,
                    project_id=project_id,
                    timeout=max(self._get_video_submit_timeout(), 90),
                )
                return self._normalize_frontend_video_submission(
                    payload,
                    project_id=project_id,
                    aspect_ratio=aspect_ratio,
                    model_key=request_model_key,
                    rpc_id=rpc_id,
                )
            except Exception as error:
                last_error = error
                # MODEL_ACCESS_DENIED 为账号权限拒绝，重试不会改变结果
                if "MODEL_ACCESS_DENIED" in str(error):
                    raise
                error_text = str(error).lower()
                is_missing_model = bool(
                    re.search(r"code\s*=\s*\[?5\]?", error_text)
                    or "not_found" in error_text
                    or "not found" in error_text
                )
                if is_missing_model and request_model_key != model_keys[-1]:
                    fallback_model_key = model_keys[-1]
                    debug_logger.log_warning(
                        "[VIDEO] Flow 未找到 relaxed 模型 key，回退同一时长标准 key: "
                        f"{request_model_key} -> {model_keys[-1]}"
                    )
                    continue
                retry_handler = getattr(
                    self, "_handle_retryable_generation_error", None
                )
                if retry_handler is None:
                    if retry_attempt >= max_retries - 1:
                        raise
                    continue
                if "public_error_unusual_activity" in error_text:
                    unusual_activity_hits += 1
                if (
                    retry_attempt >= max_retries - 1
                    or unusual_activity_hits > UNUSUAL_ACTIVITY_SAME_TOKEN_RETRIES
                ):
                    # 不再同号重试，但仍需通知打码服务自愈（清缓存/重建浏览器）
                    await self._notify_browser_captcha_error(
                        browser_id=getattr(error, "browser_ref", None) or browser_id,
                        project_id=project_id,
                        error_reason=self._get_retry_reason(str(error))
                        or str(error)[:120],
                        error_message=str(error),
                    )
                    raise
                should_retry = await retry_handler(
                    error,
                    retry_attempt,
                    max_retries,
                    browser_id,
                    project_id,
                    "[VIDEO] ",
                )
                if not should_retry:
                    raise
            finally:
                await self._notify_browser_captcha_request_finished(browser_id)
        raise last_error or RuntimeError("Flow frontend video generation failed")

    async def generate_video_text(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        use_v2_model_config: bool = False,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="text",
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def generate_video_reference_images(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        reference_images: List[Dict],
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        media_ids = [
            str(item.get("mediaId") or item.get("name") or "").strip()
            for item in reference_images or []
            if isinstance(item, dict)
        ]
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="references",
            reference_media_ids=media_ids,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def generate_video_start_end(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        start_media_id: str,
        end_media_id: str,
        use_v2_model_config: bool = False,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="start_end",
            start_media_id=start_media_id,
            end_media_id=end_media_id,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def generate_video_start_image(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        start_media_id: str,
        use_v2_model_config: bool = False,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="start",
            start_media_id=start_media_id,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def generate_video_extend(
        self,
        at: str,
        project_id: str,
        prompt: str,
        model_key: str,
        aspect_ratio: str,
        video_media_id: str,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="extend",
            video_media_id=video_media_id,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def generate_omni_reference_video(
        self,
        at: str,
        st: str,
        project_id: str,
        prompt: str,
        aspect_ratio: str,
        reference_media_ids: List[str],
        model_usage_key: str = "macaron_cookie_r2v_10s",
        model_display_name: str = "Omni 1.2 Flash",
        duration: int = 10,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> Dict[str, Any]:
        return await self._current_generate_video(
            project_id=project_id,
            prompt=prompt,
            model_key=model_usage_key,
            aspect_ratio=aspect_ratio,
            mode="references",
            reference_media_ids=reference_media_ids,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def upsample_video(
        self,
        at: str,
        project_id: str,
        video_media_id: str,
        aspect_ratio: str,
        resolution: str,
        model_key: str,
        user_paygate_tier: str = "PAYGATE_TIER_ONE",
        token_id: Optional[int] = None,
        token_video_concurrency: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        return await self._current_generate_video(
            project_id=project_id,
            prompt="",
            model_key=model_key,
            aspect_ratio=aspect_ratio,
            mode="upsample",
            video_media_id=video_media_id,
            resolution=resolution,
            token_id=token_id,
            token_video_concurrency=token_video_concurrency,
            google_cookies=google_cookies,
        )

    async def check_video_status(
        self,
        at: str,
        operations: List[Dict],
        token_id: Optional[int] = None,
        google_cookies: Optional[str] = None,
    ) -> dict:
        operation_ids: List[str] = []
        for operation in operations or []:
            operation_id = str(
                (operation or {}).get("name")
                or ((operation or {}).get("operation") or {}).get("name")
                or ""
            ).strip()
            if operation_id and operation_id not in operation_ids:
                operation_ids.append(operation_id)
        if not operation_ids:
            raise ValueError("视频状态查询缺少 Flow frontend operation ID")
        first_operation = operations[0] if operations else {}
        project_id = str((first_operation or {}).get("projectId") or "").strip()
        payload = await self._current_rpc(
            rpc_id="jwpduf",
            argument=[None, None, [[operation_id] for operation_id in operation_ids]],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id or None,
            timeout=max(self._get_video_poll_timeout(), 30),
        )
        normalized = self._normalize_frontend_video_status(payload, operations)
        checked_operations = normalized.get("operations") or []
        for operation in checked_operations:
            if "SUCCESSFUL" in str(operation.get("status") or ""):
                continue
            operation_body = operation.get("operation") or {}
            metadata = operation_body.get("metadata") or {}
            video_info = (
                metadata.get("video") if isinstance(metadata.get("video"), dict) else {}
            )
            media_name = str(
                operation.get("mediaName")
                or video_info.get("mediaName")
                or operation.get("name")
                or operation_body.get("name")
                or ""
            ).strip()
            if not media_name:
                continue
            try:
                operation_id = str(
                    operation.get("name") or operation_body.get("name") or ""
                ).strip()
                media = await self.get_media(
                    at,
                    media_name,
                    google_cookies=google_cookies,
                    token_id=token_id,
                    project_id=project_id or None,
                    operation_id=operation_id or None,
                )
            except Exception as media_error:
                debug_logger.log_warning(
                    f"[VIDEO POLL] media fallback failed for {media_name}: {media_error}"
                )
                continue
            video_url = str((media.get("video") or {}).get("fifeUrl") or "").strip()
            if "/video/" not in video_url:
                continue
            video_info = dict(video_info or {})
            video_info["fifeUrl"] = video_url
            video_info.setdefault("mediaName", media_name)
            metadata = dict(metadata)
            metadata["video"] = video_info
            operation_body = dict(operation_body)
            operation_body["metadata"] = metadata
            operation["operation"] = operation_body
            operation["status"] = "MEDIA_GENERATION_STATUS_SUCCESSFUL"
            operation["progress"] = 100
        return normalized

    async def run_concatenation(
        self,
        at: str,
        original_media_id: str,
        extend_media_id: str,
        **_: Any,
    ) -> dict:
        raise RuntimeError(
            "Current Flow frontend does not expose a media concatenation RPC"
        )

    async def poll_concatenation_status(
        self,
        at: str,
        operation_name: str,
        timeout: int = 300,
        poll_interval: int = 3,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> dict:
        raise RuntimeError(
            "Current Flow frontend does not expose a media concatenation RPC"
        )

    async def get_flow_creation_agent_session(
        self,
        at: str,
        project_id: str,
        *,
        account_id: Optional[str] = None,
        allow_global_fallback: bool = True,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> Optional[str]:
        payload = await self._current_rpc(
            rpc_id="mrlkwd",
            argument=[project_id],
            google_cookies=google_cookies,
            token_id=token_id,
            project_id=project_id,
        )
        return self._find_uuid_value(payload, excluded={project_id}) or None

    async def get_flow_creation_agent_session_detail(
        self,
        at: str,
        agent_session_id: str,
        *,
        account_id: Optional[str] = None,
        google_cookies: Optional[str] = None,
        token_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        payload = await self._current_rpc(
            rpc_id="GN0Bre",
            argument=[agent_session_id],
            google_cookies=google_cookies,
            token_id=token_id,
        )
        return {"session": payload, "frontendRpc": "GN0Bre"}

    async def create_flow_entity(self, *args: Any, **kwargs: Any) -> str:
        raise RuntimeError(
            "Flow entities are submitted through the current reference-media RPC"
        )

    async def copy_project_media_to_character_slot(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        raise RuntimeError(
            "Character media is submitted through the current reference-media RPC"
        )

    async def stream_flow_creation_agent(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> List[Dict[str, Any]]:
        raise RuntimeError(
            "Direct AI Sandbox agent streaming is retired; use current generation RPCs"
        )

    async def _warmup_flow_video_frontend_context(
        self, *args: Any, **kwargs: Any
    ) -> None:
        return None

    async def _labs_trpc_get_with_st(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        raise RuntimeError("The retired Labs tRPC transport is disabled")

    async def _labs_trpc_post_with_st(
        self, *args: Any, **kwargs: Any
    ) -> Dict[str, Any]:
        raise RuntimeError("The retired Labs tRPC transport is disabled")

    async def _aisandbox_request(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        raise RuntimeError("The retired AI Sandbox REST transport is disabled")
