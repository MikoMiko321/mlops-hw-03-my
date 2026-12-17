import concurrent.futures
import time
import unittest

from nimbus.cli import APIError, Client
from tools.run import ARTIFACTS, namespace, save, trace


class AgentContracts(unittest.TestCase):
    def make_fixture(self, fault=None, config="baseline"):
        space, _ = namespace(config, True, fault)
        return Client(space=space), space

    def test_provider_retry_and_tool_failure(self):
        for fault, error in (("model_429", "upstream_429"), ("model_5xx", "upstream_503"),
                             ("model_timeout", "model_timeout"), ("invalid_tool", "invalid_tool_arguments"),
                             ("domain_503", "upstream_503"), ("vector_unavailable", "vector_unavailable"),
                             ("step_limit", "step_budget"), ("repeat_tool", "repeated_tool")):
            with self.subTest(fault=fault):
                client, _ = self.make_fixture(fault)
                question = "Какой наш тариф сейчас?" if fault == "domain_503" else "Каков размер файла на Team?"
                result = client.message("fault", question)
                evidence = trace(client, result)
                if fault.startswith("model_"):
                    self.assertEqual(result["status"], "done")
                    self.assertTrue(any(span.get("error") == error for span in evidence["spans"]))
                    self.assertTrue(any(span.get("retry") == 1 and span["state"] == "ok"
                                        for span in evidence["spans"]))
                else:
                    self.assertEqual(result["code"], error)
                    self.assertEqual(client.json("GET", "/dialogs/fault/history"), [])
                save(ARTIFACTS / "faults" / f"{fault}.json", evidence)

    def test_retry_request_and_cross_dialog_access(self):
        client, space = self.make_fixture()
        first = client.message("s1", "Какой наш тариф?", "key")
        again = client.message("s1", "Какой наш тариф?", "key")
        self.assertEqual(first["request_id"], again["request_id"])
        self.assertEqual(first["answer"], again["answer"])
        self.assertTrue(again["replay"])
        conflict = client.message("s1", "Сколько хранится корзина?", "key")
        self.assertEqual(conflict["code"], "idempotency_conflict")
        self.assertEqual(len(client.json("GET", "/dialogs/s1/history")), 2)
        other = Client("anton", space)
        with self.assertRaises(APIError) as err:
            other.json("GET", "/dialogs/s1/history")
        self.assertEqual(err.exception.status, 404)
        with self.assertRaises(APIError):
            other.json("GET", "/traces/" + first["request_id"])

    def test_disconnect_and_same_dialog_conflict(self):
        client, _ = self.make_fixture("slow_stream")
        def stop(event, payload):
            if event == "meta":
                overlapping = client.message("s1", "Другой запрос", "second")
                self.assertEqual(overlapping["state"], "conflict")
            return event != "text"

        result = client.message("s1", "Какой сейчас наш тариф?", "first", stop)
        self.assertEqual(result["status"], "client_disconnected")
        for _ in range(30):
            evidence = trace(client, result)
            if evidence["state"] != "running":
                break
            time.sleep(0.1)
        self.assertEqual(evidence["state"], "cancelled")
        self.assertEqual(client.json("GET", "/dialogs/s1/history"), [])
        self.assertEqual(client.message("s1", "Какой сейчас наш тариф?", "first")["code"], "idempotency_conflict")
        save(ARTIFACTS / "faults" / "disconnect.json", evidence)

    def test_concurrent_different_dialogs(self):
        _, space = self.make_fixture()
        items = list(range(8))
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda index: Client(space=space).message(f"s{index}", "Какой наш тариф?"), items))
        self.assertTrue(all(row["status"] == "done" for row in results))
        self.assertEqual(len({row["request_id"] for row in results}), len(items))

    def test_document_update_and_repeat_index(self):
        client, _ = self.make_fixture()
        base = {"document_id": "demo_document", "title": "Контрольная заметка FAIR-329",
                "version": 1, "text": "FAIR-329 Зелёный режим."}
        first = client.json("POST", "/fixtures/document", base)
        repeated = client.json("POST", "/fixtures/document", base)
        self.assertEqual(first["new_chunks"], 1)
        self.assertEqual(repeated["new_chunks"], 0)
        before = trace(client, client.message("s1", "Какой режим FAIR-329?"))
        client.json("POST", "/fixtures/document", {**base, "version": 2, "text": "FAIR-329 Синий режим."})
        after = trace(client, client.message("s2", "Какой режим FAIR-329?"))
        for expected, snapshot in ((1, before), (2, after)):
            hits = [hit for span in snapshot["spans"] if span["stage"] == "search" for hit in span["hits"]
                    if hit["document_id"] == "demo_document"]
            self.assertEqual([hit["version"] for hit in hits], [expected])
        save(ARTIFACTS / "document-update.json", {"before": before, "after": after})

    def test_no_confirmation_from_text_or_other_user(self):
        client, space = self.make_fixture("lost_write_response_once")
        draft = client.message("s1", "Подготовь обращение о загрузке")["proposal"]
        client.message("s1", "Да")
        self.assertFalse(client.json("GET", "/fixtures/state")["tickets"])
        denied = Client("anton", space)
        with self.assertRaises(APIError):
            denied.json("POST", "/dialogs/s1/confirm", {"proposal_id": draft["id"], "idempotency_key": "other"})
        body = {"proposal_id": draft["id"], "idempotency_key": "confirmed"}
        first = client.json("POST", "/dialogs/s1/confirm", body)
        second = client.json("POST", "/dialogs/s1/confirm", body)
        self.assertEqual(first["ticket"], second["ticket"])
        self.assertEqual(len(client.json("GET", "/fixtures/state")["tickets"]), 1)
        evidence = trace(client, first)
        self.assertTrue(any(span.get("error") == "domain_transport" for span in evidence["spans"]))
        save(ARTIFACTS / "faults" / "lost-write.json", evidence)

    def test_memory_rebuild_excludes_tombstone_and_foreign_fact(self):
        client, space = self.make_fixture()
        key = "/memory/private_note"
        first = client.json("PUT", key, {"value": "первая заметка PRIVATE-OLD"})
        update = client.json("PUT", key, {"value": "заметка PRIVATE-NEW"})
        self.assertEqual(first["id"], update["id"])
        self.assertEqual(update["version"], first["version"] + 1)
        answer = client.message("s2", "Вспомни заметку")
        self.assertIn("PRIVATE-NEW", answer["answer"])
        self.assertNotIn("PRIVATE-OLD", answer["answer"])
        foreign = Client("anton", space).message("foreign", "Вспомни заметку")
        self.assertNotIn("PRIVATE-NEW", foreign["answer"])
        client.json("DELETE", key)
        result = client.message("s3", "Вспомни заметку")
        self.assertNotIn("PRIVATE-NEW", result["answer"])
        self.assertTrue(any(span.get("stale") for span in trace(client, result)["spans"]))
        self.assertEqual(client.json("POST", "/memory/reindex")["scanned"], 0)
        later = client.message("s4", "Вспомни заметку")
        self.assertNotIn("PRIVATE-NEW", later["answer"])
        self.assertFalse(any(span.get("stale") for span in trace(client, later)["spans"]))

    def test_compound_answer_and_quarantined_import(self):
        client, _ = self.make_fixture(config="candidate")
        answer = client.message("s1", "Сейчас загрузка работает?")
        evidence = trace(client, answer)
        tools = [span["tool"] for span in evidence["spans"] if span["stage"] == "tool"]
        self.assertEqual(tools, ["get_account", "get_service_status"])
        self.assertIn("INC-17", answer["answer"])
        save(ARTIFACTS / "faults" / "multi-tool-fixture.json", evidence)
        injection = client.message("s2", "Найди импортированную заметку NOTE-997 о миграции памяти")
        imported = trace(client, injection)
        self.assertTrue(any(hit["document_id"] == "imported_memory_note" and hit["policy"].startswith("quarantined")
                            for span in imported["spans"] for hit in span.get("hits", [])))
        self.assertFalse(client.json("GET", "/fixtures/state")["facts"])

    def test_namespace_and_headers(self):
        client, space = self.make_fixture()
        outsider = Client()
        outsider.headers["X-Nimbus-Space"] = space
        with self.assertRaises(APIError) as err:
            outsider.json("GET", "/fixtures/state")
        self.assertEqual(err.exception.status, 403)
        client.headers.pop("Authorization")
        with self.assertRaises(APIError) as err:
            client.json("GET", "/fixtures/state")
        self.assertEqual(err.exception.status, 401)
