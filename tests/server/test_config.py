"""``config.jsonc``：JSONC 读取、多项目、旧 app.ini 迁移与规范化写回。"""
from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from unittest import mock

from server import config
from server.config import (
    ConfigError, DEFAULT_PORTS, default_config, load, loads_jsonc,
    middleware_config, save,
)

SAMPLE = """\
// 顶部注释
{
  "version": 1,
  "server": { "bind": "0.0.0.0", "log": "", "verbose": true },
  "ui": { "enabled": true, "port": 8081 },
  "activeProject": "shop",
  "projects": [
    {
      "id": "shop",
      "name": "订单系统",
      "data": "data/shop",
      "services": {
        "redis": { "enabled": true, "port": 6380, "requirepass": "s3cret", "dbs": "32" },
        "s3": { "enabled": false, "port": 9001, "anonymous": "true" },
      },
    },
    {
      "id": "bi",
      "name": "报表",
      "data": "../bi-data",
      "services": {
        "mongo": { "enabled": true, "port": 27018 },
      },
    },
  ],
}
"""


class _TempDirCase(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="sqliteany_cfg_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def write(self, text: str, name: str = "config.jsonc") -> str:
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
        return path


class JsoncParseTest(unittest.TestCase):
    def test_comments_and_trailing_commas(self):
        value = loads_jsonc("""{
            // 行注释
            "a": 1, /* 块注释 */
            "b": [1, 2,],
        }""")
        self.assertEqual(value, {"a": 1, "b": [1, 2]})

    def test_comment_markers_inside_strings_are_kept(self):
        value = loads_jsonc('{"url": "http://x//y", "text": "/*not*/"}')
        self.assertEqual(value["url"], "http://x//y")
        self.assertEqual(value["text"], "/*not*/")

    def test_commas_inside_strings_survive_trailing_comma_strip(self):
        value = loads_jsonc('{"text": "a,]", "items": [1,],}')
        self.assertEqual(value["text"], "a,]")
        self.assertEqual(value["items"], [1])

    def test_invalid_json_raises(self):
        with self.assertRaises(ValueError):
            loads_jsonc("{bad}")


class LoadJsoncTest(_TempDirCase):
    def test_sample_values(self):
        cfg = load(self.write(SAMPLE))
        self.assertEqual(cfg.bind, "0.0.0.0")
        self.assertEqual(cfg.log, "")
        self.assertTrue(cfg.verbose)
        self.assertEqual(cfg.ui_port, 8081)
        self.assertTrue(cfg.ui_enabled)
        self.assertEqual(cfg.active_project, "shop")
        self.assertEqual([p.id for p in cfg.projects], ["shop", "bi"])
        self.assertEqual(cfg.project().name, "订单系统")
        self.assertTrue(os.path.isabs(cfg.project().data))
        self.assertTrue(cfg.project().data.endswith(os.path.join("data", "shop")))
        self.assertTrue(cfg.projects[1].data.endswith("bi-data"))

        redis = cfg.project("shop").service("redis")
        self.assertTrue(redis.enabled)
        self.assertEqual(redis.port, 6380)
        self.assertEqual(redis.options["dbs"], 32)  # 字符串按默认类型转 int
        self.assertEqual(redis.options["requirepass"], "s3cret")
        s3 = cfg.project("shop").service("s3")
        self.assertFalse(s3.enabled)
        self.assertIs(s3.options["anonymous"], True)
        mongo = cfg.project("bi").service("mongo")
        self.assertTrue(mongo.enabled)
        self.assertEqual(cfg.warnings, [])

    def test_missing_services_get_defaults_and_disabled(self):
        cfg = load(self.write(SAMPLE))
        for name in config.PROJECT_SERVICES:
            self.assertIsNotNone(cfg.project("shop").service(name))
        self.assertFalse(cfg.project("shop").service("nacos").enabled)
        self.assertEqual(cfg.project("shop").service("nacos").port,
                         DEFAULT_PORTS["nacos"])

    def test_duplicate_project_id_gets_suffix(self):
        path = self.write("""{
          "projects": [
            {"id": "a", "name": "A"},
            {"id": "a", "name": "B"}
          ]
        }""")
        cfg = load(path)
        self.assertEqual([p.id for p in cfg.projects], ["a", "a-2"])
        self.assertTrue(any("重复" in warning for warning in cfg.warnings))

    def test_unknown_keys_warn_but_are_preserved(self):
        path = self.write("""{
          "custom": {"x": 1},
          "projects": [{
            "id": "a", "name": "A",
            "services": {"redis": {"port": 6380, "bogus": 1}}
          }]
        }""")
        cfg = load(path)
        self.assertTrue(any("bogus" in warning for warning in cfg.warnings))
        out = os.path.join(self.dir, "out.jsonc")
        save(cfg, out)
        data = loads_jsonc(open(out, encoding="utf-8").read())
        self.assertEqual(data["custom"], {"x": 1})
        self.assertEqual(data["projects"][0]["services"]["redis"]["bogus"], 1)

    def test_invalid_json_file_raises_config_error(self):
        with self.assertRaises(ConfigError):
            load(self.write("{oops", "bad.jsonc"))

    def test_missing_file_returns_default(self):
        path = os.path.join(self.dir, "none.jsonc")
        cfg = load(path)
        self.assertEqual(len(cfg.projects), 1)
        self.assertEqual(cfg.projects[0].id, "default")
        self.assertTrue(cfg.warnings)


class SaveTest(_TempDirCase):
    def test_roundtrip_is_normalized_and_keeps_disabled(self):
        cfg = load(self.write(SAMPLE))
        out = os.path.join(self.dir, "saved.jsonc")
        save(cfg, out)
        text = open(out, encoding="utf-8").read()
        self.assertTrue(text.startswith("// SQLiteAnything 配置"))
        self.assertNotIn("// 顶部注释", text)  # 规范化重写：注释会丢

        again = load(out)
        self.assertEqual(again.active_project, "shop")
        self.assertEqual(again.project("shop").service("s3").port, 9001)
        self.assertFalse(again.project("shop").service("s3").enabled)
        self.assertEqual(again.projects[1].name, "报表")

    def test_data_path_is_relative_when_under_config_dir(self):
        cfg = load(self.write(SAMPLE))
        out = os.path.join(self.dir, "saved.jsonc")
        save(cfg, out)
        data = loads_jsonc(open(out, encoding="utf-8").read())
        self.assertEqual(data["projects"][0]["data"], "data/shop")
        self.assertTrue(data["projects"][1]["data"].endswith("bi-data"))

    def test_legacy_config_cannot_be_saved(self):
        legacy = self.write("[server]\nbind = 127.0.0.1\n", "app.ini")
        cfg = load(legacy)
        self.assertTrue(cfg.legacy)
        with self.assertRaises(ConfigError):
            save(cfg)


class LegacyIniTest(_TempDirCase):
    def test_reads_old_sections(self):
        path = os.path.join(self.dir, "app.ini")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("""\
[server]
bind = 0.0.0.0
data = data
log =

[redis]
port = 6380
requirepass = s3cret
dbs = 32

[mongo]
enabled = false
port = 27018

[ui]
port = 8081
""")
        cfg = load(path)
        self.assertTrue(cfg.legacy)
        self.assertEqual(cfg.bind, "0.0.0.0")
        self.assertEqual(cfg.log, "")
        self.assertEqual(cfg.ui_port, 8081)
        self.assertTrue(cfg.ui_enabled)
        redis = cfg.project().service("redis")
        self.assertTrue(redis.enabled)
        self.assertEqual(redis.port, 6380)
        self.assertEqual(redis.options["dbs"], 32)
        mongo = cfg.project().service("mongo")
        self.assertFalse(mongo.enabled)
        self.assertEqual(mongo.port, 27018)

    def test_auto_migration(self):
        legacy = os.path.join(self.dir, "app.ini")
        target = os.path.join(self.dir, "config.jsonc")
        with open(legacy, "w", encoding="utf-8") as fh:
            fh.write("[server]\ndata = data\n\n[redis]\nport = 6380\n")
        with mock.patch.object(config, "LEGACY_INI", config.Path(legacy)), \
                mock.patch.object(config, "DEFAULT_CONFIG", config.Path(target)):
            cfg = load()
        self.assertTrue(os.path.exists(target))
        self.assertFalse(os.path.exists(legacy))
        self.assertTrue(os.path.exists(legacy + ".bak"))
        self.assertFalse(cfg.legacy)
        self.assertEqual(cfg.project().service("redis").port, 6380)
        self.assertTrue(any("迁移" in warning for warning in cfg.warnings))


class DefaultConfigTest(unittest.TestCase):
    def test_default_has_all_services_enabled(self):
        cfg = default_config()
        self.assertEqual(cfg.project().id, "default")
        for name in config.PROJECT_SERVICES:
            self.assertTrue(cfg.project().service(name).enabled)
            self.assertEqual(cfg.project().service(name).port, DEFAULT_PORTS[name])


class MiddlewareConfigTest(_TempDirCase):
    def test_option_name_mapping(self):
        path = self.write("""{
          "projects": [{
            "id": "a", "name": "A", "data": "data/a",
            "services": {
              "redis": {"port": 6380, "requirepass": "pw", "dbs": 8},
              "mongo": {"port": 27018, "auth": "u:p"},
              "neo4j": {"port": 7688, "auth": "n:p"},
              "s3": {"port": 9001, "anonymous": true}
            }
          }]
        }""")
        cfg = load(path)
        project = cfg.project("a")
        redis = middleware_config(cfg, project, "redis")
        self.assertEqual(redis["requirepass"], "pw")
        self.assertEqual(redis["dbs"], 8)
        self.assertEqual(redis["port"], 6380)
        mongo = middleware_config(cfg, project, "mongo")
        self.assertEqual(mongo["mongoauth"], "u:p")
        self.assertNotIn("auth", mongo)
        neo4j = middleware_config(cfg, project, "neo4j")
        self.assertEqual(neo4j["neo4jauth"], "n:p")
        s3 = middleware_config(cfg, project, "s3")
        self.assertIs(s3["allow_anonymous"], True)
        self.assertEqual(s3["access_key"], "sqliteany")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
