import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cn_futures_ref import codex_ai


class CodexAiTests(unittest.TestCase):
    def test_loads_current_codex_style_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config.toml").write_text(
                'model_provider = "OpenAI"\n[model_providers.OpenAI]\nbase_url = "http://api.test/v1"\n',
                encoding="utf-8",
            )
            (root / "auth.json").write_text(
                json.dumps({"OPENAI_API_KEY": "secret"}), encoding="utf-8"
            )
            with patch.dict(os.environ, {"CN_FUTURES_REF_CODEX_HOME": directory}):
                settings = codex_ai.load_settings()
        self.assertEqual(settings.responses_url, "http://api.test/v1/responses")
        self.assertEqual(settings.api_key, "secret")
        self.assertEqual(settings.model, "gpt-5.6-sol")
        self.assertEqual(settings.reasoning_effort, "high")

    def test_loads_provider_command_auth_and_configured_model(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            key_file = root / "cliproxy-api-key"
            key_file.write_text("cliproxy-secret\n", encoding="utf-8")
            (root / "config.toml").write_text(
                'model_provider = "cliproxy"\n'
                'model = "gpt-6.2-sol"\n'
                'model_reasoning_effort = "xhigh"\n'
                '[model_providers.cliproxy]\n'
                'base_url = "https://proxy.test/v1"\n'
                '[model_providers.cliproxy.auth]\n'
                'command = "/bin/cat"\n'
                f'args = ["{key_file}"]\n',
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"CN_FUTURES_REF_CODEX_HOME": directory}):
                settings = codex_ai.load_settings()
        self.assertEqual(settings.provider, "cliproxy")
        self.assertEqual(settings.responses_url, "https://proxy.test/v1/responses")
        self.assertEqual(settings.api_key, "cliproxy-secret")
        self.assertEqual(settings.model, "gpt-6.2-sol")
        self.assertEqual(settings.reasoning_effort, "xhigh")

    def test_request_pins_model_effort_and_structured_output(self):
        payload = codex_ai.build_request({
            "venue": "CFFEX", "title": "公告", "published_date": "2026-09-02",
            "source_url": "https://example.test/notice", "extracted_text": "正文",
        }, [])
        self.assertEqual(payload["model"], "gpt-5.6-sol")
        self.assertEqual(payload["reasoning"], {"effort": "high"})
        self.assertFalse(payload["store"])
        self.assertEqual(payload["text"]["format"]["type"], "json_schema")
        schema = payload["text"]["format"]["schema"]
        self.assertIn("order_limit_rules", schema["properties"])
        self.assertIn("ORDER_LIMIT", schema["properties"]["relevance"]["enum"])


if __name__ == "__main__":
    unittest.main()
