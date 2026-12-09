"""Unit tests for Nano Banana 3 (PAPER_VOLCANO_VERTEX), 14 ratios, 8K, layers (b7qELb), and SVG (NY6MHc)."""

import base64
import types
import unittest
from unittest.mock import AsyncMock

from src.api.routes import _build_gemini_parts_from_output
from src.core.account_tiers import (
    PAYGATE_TIER_ONE,
    PAYGATE_TIER_TWO,
    get_required_paygate_tier_for_model,
)
from src.core.model_resolver import (
    ALL_FLOW_IMAGE_ASPECTS,
    extract_image_extra_params,
    resolve_model_name,
)
from src.services.flow_client import FlowClient
from src.services.generation_handler import MODEL_CONFIG


PROJECT_ID = "01234567-89ab-cdef-0123-456789abcdef"
MEDIA_ID = "11234567-89ab-cdef-0123-456789abcdef"


class NanoBanana3ProtocolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = FlowClient(proxy_manager=None)

    def test_all_14_aspect_ratio_enums(self):
        expected = {
            "1:1": 1,
            "9:16": 2,
            "16:9": 3,
            "3:4": 4,
            "4:3": 5,
            "2:3": 6,
            "3:2": 7,
            "4:5": 8,
            "5:4": 9,
            "21:9": 10,
            "1:4": 11,
            "4:1": 12,
            "1:8": 13,
            "8:1": 14,
        }
        for ratio, enum_val in expected.items():
            with self.subTest(ratio=ratio):
                self.assertEqual(
                    self.client._map_frontend_image_aspect_ratio(ratio), enum_val
                )

    def test_nb3_catalog_covers_14_aspects_and_4_sizes_plus_layers_and_svg(self):
        self.assertEqual(len(ALL_FLOW_IMAGE_ASPECTS), 14)
        for aspect in ALL_FLOW_IMAGE_ASPECTS:
            for suffix in ("", "-2k", "-4k", "-8k"):
                key = f"gemini-nano-banana-3-{aspect}{suffix}"
                self.assertIn(key, MODEL_CONFIG)
                self.assertEqual(MODEL_CONFIG[key]["model_name"], "PAPER_VOLCANO_VERTEX")
                self.assertTrue(MODEL_CONFIG[key]["listed"])
            svg_key = f"gemini-nano-banana-3-svg-{aspect}"
            self.assertIn(svg_key, MODEL_CONFIG)
            self.assertEqual(MODEL_CONFIG[svg_key]["image_task"], "svg_layers")
        self.assertIn("gemini-nano-banana-3-layers", MODEL_CONFIG)
        self.assertEqual(
            MODEL_CONFIG["gemini-nano-banana-3-layers"]["image_task"], "decompose"
        )

    def test_model_resolver_handles_nb3_aliases_ratios_sizes_and_tasks(self):
        req_4_1_8k = types.SimpleNamespace(
            generationConfig=types.SimpleNamespace(
                imageConfig=types.SimpleNamespace(aspectRatio="4:1", imageSize="8K"),
                thinkingConfig=types.SimpleNamespace(thinkingLevel="high"),
            )
        )
        self.assertEqual(
            resolve_model_name("nano-banana-3", request=req_4_1_8k, model_config=MODEL_CONFIG),
            "gemini-nano-banana-3-four-one-8k",
        )
        extra = extract_image_extra_params(req_4_1_8k)
        self.assertEqual(extra["thinking_level"], "high")
        self.assertEqual(
            get_required_paygate_tier_for_model("gemini-nano-banana-3-four-one-8k"),
            PAYGATE_TIER_TWO,
        )

        req_svg = types.SimpleNamespace(
            generationConfig=types.SimpleNamespace(
                imageConfig=types.SimpleNamespace(
                    aspectRatio="21:9", outputMimeType="image/svg+xml"
                )
            )
        )
        self.assertEqual(
            resolve_model_name("gemini-nano-banana-3", request=req_svg, model_config=MODEL_CONFIG),
            "gemini-nano-banana-3-svg-ultrawide",
        )

        req_layers = types.SimpleNamespace(
            generationConfig=types.SimpleNamespace(
                imageConfig=types.SimpleNamespace(task="decompose")
            )
        )
        self.assertEqual(
            resolve_model_name("gemini-nano-banana-3", request=req_layers, model_config=MODEL_CONFIG),
            "gemini-nano-banana-3-layers",
        )

    def test_nb3_argument_thinking_level_native_2k_and_base_plus_14_refs(self):
        refs = [{"name": MEDIA_ID, "imageInputType": "IMAGE_INPUT_TYPE_BASE"}] + [
            {"name": f"ref-{i}"} for i in range(13)
        ]
        arg = self.client._build_frontend_image_generation_argument(
            project_id=PROJECT_ID,
            prompt="edit base with 13 refs",
            model_name="PAPER_VOLCANO_VERTEX",
            aspect_ratio="4:1",
            recaptcha_token="tok",
            session_id="SESS",
            image_inputs=refs,
            thinking_level="low",
            image_resolution="2k",
        )
        req = arg[1][0]
        self.assertEqual(len(req), 18)
        self.assertEqual(len(req[2]), 14)
        self.assertEqual(req[2][0], [MEDIA_ID, None, None, None, 2])
        self.assertEqual(req[2][1], ["ref-0", None, None, None, 1])
        self.assertEqual(req[4], 12)  # 4:1
        self.assertEqual(req[5], "PAPER_VOLCANO_VERTEX")
        self.assertEqual(req[14], 2)  # low
        self.assertEqual(req[17], 2)  # native 2k

    def test_decompose_and_svg_rpc_builders_and_normalizers(self):
        dec_arg = self.client._build_frontend_decompose_layers_argument(
            project_id=PROJECT_ID,
            media_id=MEDIA_ID,
            prompt="separate hair and face",
            recaptcha_token="tok",
            seed="00000000-0000-4000-8000-000000000042",
        )
        self.assertEqual(dec_arg[0], MEDIA_ID)
        self.assertEqual(dec_arg[1], "separate hair and face")
        self.assertEqual(
            dec_arg[3],
            [None, None, [None, None, None, self.client.FLOW_APPLET_SHARE_ID_IMAGE_LAYERS]],
        )
        self.assertEqual(dec_arg[4], "00000000-0000-4000-8000-000000000042")

        dec_norm = self.client._normalize_frontend_decompose_layers_response(
            [
                [
                    ["m1", ["https://lh3.googleusercontent.com/image/layer1"]],
                    ["m2", ["https://lh3.googleusercontent.com/image/layer2"]],
                ]
            ]
        )
        self.assertEqual(len(dec_norm["layers"]), 2)
        self.assertEqual(dec_norm["layers"][0]["mediaId"], "m1")

        svg_arg = self.client._build_frontend_svg_layers_argument(
            project_id=PROJECT_ID,
            prompt="4-frame corgi run sprite",
            aspect_ratio="4:1",
            recaptcha_token="tok",
            base_media_id=MEDIA_ID,
            reference_media_ids=["r1", "r2"],
        )
        self.assertEqual(svg_arg[0], "4-frame corgi run sprite")
        self.assertEqual(svg_arg[1], 12)
        self.assertEqual(
            svg_arg[6],
            [None, None, [None, None, None, self.client.FLOW_APPLET_SHARE_ID_SVG_LAYERS]],
        )
        self.assertEqual(
            svg_arg[10],
            [
                [MEDIA_ID, None, None, None, 2],
                ["r1", None, None, None, 1],
                ["r2", None, None, None, 1],
            ],
        )

    def test_extract_nb3_model_key_from_htrjv_catalog(self):
        fake_htrjv = [
            [
                None,
                None,
                None,
                None,
                None,
                [
                    ["Nano Banana 2.1", [["BELUGA"]], True, "beluga"],
                    ["Nano Banana 3", [["PAPER_VOLCANO"]], True, "paper_volcano"],
                ],
            ]
        ]
        self.assertEqual(
            self.client._extract_nb3_model_key_from_catalog(fake_htrjv),
            "PAPER_VOLCANO",
        )

        svg_norm = self.client._normalize_frontend_svg_layers_response(
            [
                '<svg viewBox="0 0 100 100"><circle cx="50" cy="50" r="40"/></svg>',
                [["layer_bg", "image/png", "https://example.com/image/bg", "lm1"]],
                "https://example.com/image/preview",
            ]
        )
        self.assertTrue(svg_norm["svgCode"].startswith("<svg"))
        self.assertEqual(len(svg_norm["layers"]), 1)
        self.assertEqual(svg_norm["previewImageUri"], "https://example.com/image/preview")

    async def test_credits_detects_ultra_tier_two_from_nzlxg_enum(self):
        self.client._current_rpc = AsyncMock(return_value=[25007, 2, 1, 2, 0, 25007])
        res = await self.client.get_credits()
        self.assertEqual(res["credits"], 25007)
        self.assertEqual(res["userPaygateTier"], PAYGATE_TIER_TWO)

        self.client._current_rpc = AsyncMock(return_value=[1050, 1])
        res_pro = await self.client.get_credits()
        self.assertEqual(res_pro["userPaygateTier"], PAYGATE_TIER_ONE)

        # Legacy mock without tier enum still defaults cleanly
        self.client._current_rpc = AsyncMock(return_value=[500])
        res_legacy = await self.client.get_credits()
        self.assertEqual(res_legacy["userPaygateTier"], PAYGATE_TIER_ONE)

    async def test_upsample_8k_sends_resolution_enum_3(self):
        self.client._get_recaptcha_token = AsyncMock(return_value=("TOK", None))
        self.client._notify_browser_captcha_request_finished = AsyncMock()
        self.client._get_runtime_config = lambda: types.SimpleNamespace(upsample_timeout=60)
        self.client._current_rpc = AsyncMock(
            return_value=["https://lh3.googleusercontent.com/image/8k-out"]
        )
        url = await self.client.upsample_image(
            "at", PROJECT_ID, MEDIA_ID, target_resolution="UPSAMPLE_IMAGE_RESOLUTION_E"
        )
        self.assertEqual(url, "https://lh3.googleusercontent.com/image/8k-out")
        self.assertEqual(self.client._current_rpc.call_args.kwargs["argument"][1], 3)

    async def test_decompose_layers_hydrates_stub_media_via_as29s(self):
        self.client._frontend_cookie = AsyncMock()
        self.client._get_recaptcha_token = AsyncMock(return_value=("TOK", None))
        self.client._notify_browser_captcha_request_finished = AsyncMock()
        self.client._get_runtime_config = lambda: types.SimpleNamespace(
            flow_image_request_timeout=120
        )
        self.client._get_control_plane_timeout = lambda: 30
        self.client._current_rpc = AsyncMock(
            side_effect=[
                [[["m-layer-0", PROJECT_ID, "wf-1", None], ["m-layer-1", PROJECT_ID, "wf-1", None]]],
                ["m-layer-0", PROJECT_ID, ["https://storage.googleapis.com/flow/image/l0.png"]],
                ["m-layer-1", PROJECT_ID, ["https://lh3.googleusercontent.com/layer1"]],
            ]
        )
        res = await self.client.decompose_image_layers(
            "at", PROJECT_ID, MEDIA_ID, prompt="split layers"
        )
        self.assertEqual(len(res["layers"]), 2)
        self.assertEqual(res["layers"][0]["url"], "https://storage.googleapis.com/flow/image/l0.png")
        self.assertEqual(res["layers"][1]["url"], "https://lh3.googleusercontent.com/layer1")
        self.assertEqual(self.client._current_rpc.call_args_list[1].kwargs["rpc_id"], "as29s")

    async def test_gemini_parts_from_svg_data_uri(self):
        svg = '<svg xmlns="http://www.w3.org/2000/svg"><rect width="10" height="10"/></svg>'
        b64 = base64.b64encode(svg.encode("utf-8")).decode("ascii")
        parts = await _build_gemini_parts_from_output(
            f"![SVG](data:image/svg+xml;base64,{b64})"
        )
        self.assertEqual(len(parts), 1)
        self.assertEqual(parts[0]["inlineData"]["mimeType"], "image/svg+xml")
        self.assertEqual(base64.b64decode(parts[0]["inlineData"]["data"]).decode("utf-8"), svg)


if __name__ == "__main__":
    unittest.main()
