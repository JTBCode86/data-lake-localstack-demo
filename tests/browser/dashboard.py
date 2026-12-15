import os
from urllib.parse import urlparse

import pytest
from playwright.sync_api import expect, sync_playwright


@pytest.fixture
def dashboard():
    state = {
        "runs": [],
        "requests": [],
        "metrics": {
            "clientes": 2, "pedidos": 2, "pedidos_pendentes": 1,
            "receita": "200.40", "ticket_medio": "100.20",
            "linhas_validas": 3, "linhas_invalidas": 1, "pedidos_duplicados": 0,
            "taxa_validas": 75.0, "duracao_media_ms": 1500, "ingestoes_com_falha": 1,
            "por_cidade": [], "por_data": [],
        },
    }
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()

        def handle(route):
            request = route.request
            path = urlparse(request.url).path
            if path == "/api/contracts":
                route.continue_()
                return
            state["requests"].append((request.method, path, request.post_data))
            if path == "/api/queues":
                data = {"lake-file-events": {"waiting": 0}, "lake-file-events-dlq": {"waiting": 1}}
            elif path == "/api/metrics":
                data = state["metrics"]
            elif path == "/api/ingestions" and request.method == "POST":
                run = {
                    "id": "test-run", "filename": "pedidos.csv", "dataset": "pedidos",
                    "contract_version": "1.0.0", "created_at": "2026-01-01T00:00:00Z",
                    "status": "concluido", "valid_rows": 3, "invalid_rows": 1,
                }
                state["runs"] = [run]
                data = run
            elif path == "/api/ingestions":
                data = state["runs"]
            elif path.endswith("/retry") and request.method == "POST":
                state["runs"][0]["status"] = "recebido"
                data = state["runs"][0]
            elif path.endswith("/preview"):
                data = {"rows": [{"id": 101}]}
            else:
                data = {
                    **state["runs"][0],
                    "events": [{"recorded_at": "2026-01-01T00:00:00Z", "status": "recebido"}],
                    "failure_history": [{"recorded_at": "2026-01-01T00:00:01Z", "attempt": 1, "error": "falha de teste"}],
                }
            route.fulfill(json=data)

        page.route("**/api/**", handle)
        yield page, state
        browser.close()


def open_dashboard(page):
    page.goto(os.environ.get("DATALAKE_URL", "http://127.0.0.1:8000"))
    page.get_by_role("tab", name="Painel").click()
    expect(page.locator("#total")).not_to_have_text("—")
    expect(page.locator("#schema-hint")).to_contain_text("contrato v1.0.0")


def test_upload_contract_and_quality_indicators(dashboard):
    page, state = dashboard
    open_dashboard(page)
    page.get_by_label("Tipo de dados").select_option("pedidos")
    expect(page.locator("#schema-hint")).to_contain_text("id,cliente_id,data,valor")
    page.get_by_label("Escolha um arquivo CSV").set_input_files({
        "name": "pedidos.csv", "mimeType": "text/csv", "buffer": b"id,cliente_id,data,valor\n101,1,2026-01-01,10\n",
    })
    page.get_by_role("button", name="Enviar arquivo").click()
    expect(page.locator("#message")).to_contain_text("Ingestão test-run recebida")
    expect(page.locator("#revenue")).to_have_text("R$ 200,40")
    expect(page.locator("#valid-rate")).to_have_text("75%")
    expect(page.locator("#mean-duration")).to_have_text("1,5 s")
    assert any(method == "POST" and path == "/api/ingestions" and "pedidos.csv" in body
               for method, path, body in state["requests"] if body is not None)
    page.get_by_role("button", name="Ver detalhes").click()
    expect(page.get_by_label("Linha do tempo da ingestão")).to_contain_text("Falha (tentativa 1): falha de teste")


def test_reprocess_interrupted_ingestion(dashboard):
    page, state = dashboard
    state["runs"] = [{
        "id": "test-run", "filename": "clientes.csv", "dataset": "clientes",
        "created_at": "2026-01-01T00:00:00Z", "status": "interrompido",
    }]
    open_dashboard(page)
    page.get_by_role("button", name="Ver detalhes").click()
    expect(page.locator("#timeline")).to_contain_text("falha de teste")
    page.get_by_role("button", name="Reprocessar", exact=True).click()
    expect(page.locator("#details")).to_contain_text("Ingestão test-run reenviada")
    expect(page.locator("#timeline")).to_be_empty()
    expect(page.locator("#runs")).to_contain_text("recebido")
    assert any(method == "POST" and path == "/api/ingestions/test-run/retry"
               for method, path, _ in state["requests"])
