"""El ranking no mezcla componentes: cada lista ordena por una sola medida."""
import pandas as pd
import pytest
from fastapi.testclient import TestClient

import main


def _fila(org, area, con=None, ope=None, iri=0.0):
    return {"Organismo": org, "Area": area, "Riesgo Financiero": None, "Riesgo Contratación": con,
            "Riesgo Operativo": ope, "Riesgo Datos": None, "IRI (Score)": iri,
            "Estado": "🟢 BAJO", "Fuente": "prueba"}


@pytest.fixture
def client(tmp_path, monkeypatch):
    ruta = tmp_path / "m.csv"
    pd.DataFrame([
        _fila("Juzgado poco vacante", "Poder Judicial — Federal", ope=10, iri=10),
        _fila("Juzgado muy vacante", "Poder Judicial — Nacional", ope=100, iri=100),
        _fila("Instituto directo", "Administración Central", con=92, iri=92),
        _fila("Ministerio", "Administración Central", con=20, iri=20),
        _fila("Bloque", "Poder Legislativo", ope=33, iri=12),
        _fila("Sin datos", "Administración Central"),
    ]).to_csv(ruta, index=False, encoding="utf-8-sig")
    monkeypatch.setattr(main, "CSV_PATH", str(ruta))
    return TestClient(main.app)


def _nombres(r, lista):
    return [o["Organismo"] for o in r.json()["listas"][lista]["organismos"]]


def test_top_riesgo_entrega_una_lista_por_componente(client):
    r = client.get("/top-riesgo")
    assert _nombres(r, "vacancia") == ["Juzgado muy vacante", "Juzgado poco vacante"]
    assert _nombres(r, "contratacion") == ["Instituto directo", "Ministerio"]
    assert _nombres(r, "legislativo") == ["Bloque"]
    assert "organismos" not in r.json()


def test_n_limita_cada_lista(client):
    r = client.get("/top-riesgo?n=1")
    assert [len(v["organismos"]) for v in r.json()["listas"].values()] == [1, 1, 1]


def test_el_tablero_no_tiene_ranking_mezclado(client):
    html = client.get("/dashboard").text
    for lista in ("vacancia", "contratacion", "legislativo"):
        assert f'id="chart-{lista}"' in html
    assert "top 30 de mayor riesgo" not in html
    assert "30 organismos con mayor IRI" not in html
    assert "Top N organismos de mayor IRI" not in html
