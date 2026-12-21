"""El IRI judicial usa un solo componente medido: la tasa de vacancia como R_O."""
import connector


def _df(monkeypatch):
    mag = (
        [{"camara": "Cámara A", "tipo_justicia": "Nacional", "vacante": v}
         for v in [True] * 3 + [False] * 7]
        + [{"camara": "Cámara B", "tipo_justicia": "Federal", "vacante": False}] * 10
    )
    monkeypatch.setattr(connector, "_fetch_justicia_magistrados", lambda: mag)
    monkeypatch.setattr(connector, "_fetch_justicia_vacantes_lista", lambda: None)
    return connector.build_judicial_df().set_index("Organismo")


def test_la_vacancia_es_el_riesgo_operativo_y_el_resto_queda_sin_dato(monkeypatch):
    df = _df(monkeypatch)
    a = df.loc["Cámara A"]
    assert a["Riesgo Operativo"] == 30.0
    for col in ("Riesgo Financiero", "Riesgo Contratación", "Riesgo Datos"):
        assert a[col] is None or a[col] != a[col]  # sin dato
    assert a["IRI (Score)"] == 30.0


def test_sin_vacantes_el_puntaje_es_cero_y_no_hay_piso(monkeypatch):
    assert _df(monkeypatch).loc["Cámara B", "IRI (Score)"] == 0.0


def test_no_hay_filas_institucionales_con_la_tasa_global(monkeypatch):
    df = _df(monkeypatch)
    assert "Corte Suprema de Justicia" not in df.index
    assert len(df) == 2
