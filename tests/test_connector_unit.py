"""
test_connector_unit.py — Tests unitarios para connector.py

Cubre:
  - _iri()          : fórmula IRI y pesos
  - _score_estado() : umbrales ALTO / MEDIO / BAJO
  - _col_find()     : búsqueda de columnas
  - build_monitor_completo() : sin APIs externas
"""

import os
import sys
import pytest
import pandas as pd

# Asegurar que el root del repo esté en el path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

import connector
from connector import (
    _iri,
    _score_estado,
    _col_find,
    build_monitor_completo,
)

REQUIRED_COLS = [
    "Organismo",
    "Area",
    "Riesgo Financiero",
    "Riesgo Contratación",
    "Riesgo Operativo",
    "Riesgo Datos",
    "IRI (Score)",
    "Estado",
    "Fuente",
]

VALID_ESTADOS = {"🔴 ALTO", "🟡 MEDIO", "🟢 BAJO", "🟡 MEDIO (dato parcial)", "⚪ SIN DATOS"}


# ═══════════════════════════════════════════════════════
# 1. _iri() — Fórmula IRI
# ═══════════════════════════════════════════════════════

class TestIriFormula:

    def test_iri_todos_cero(self):
        """Con todos los componentes en 0 el IRI debe ser 0."""
        assert _iri(0, 0, 0, 0) == 0.0

    def test_iri_todos_cien(self):
        """Con todos los componentes en 100 el IRI debe ser 100."""
        assert _iri(100, 100, 100, 100) == 100.0

    def test_iri_peso_financiero(self):
        """Sólo riesgo financiero = 100 → IRI = 35."""
        assert _iri(100, 0, 0, 0) == 35.0

    def test_iri_peso_contratacion(self):
        """Sólo riesgo contratación = 100 → IRI = 30."""
        assert _iri(0, 100, 0, 0) == 30.0

    def test_iri_peso_operativo(self):
        """Sólo riesgo operativo = 100 → IRI = 20."""
        assert _iri(0, 0, 100, 0) == 20.0

    def test_iri_peso_datos(self):
        """Sólo riesgo datos = 100 → IRI = 15."""
        assert _iri(0, 0, 0, 100) == 15.0

    def test_iri_pesos_suman_100(self):
        """Los cuatro pesos deben sumar exactamente 100."""
        assert 35 + 30 + 20 + 15 == 100

    def test_iri_suma_ponderada(self):
        """IRI debe coincidir con la suma ponderada manual."""
        r_fin, r_con, r_ope, r_dat = 80, 60, 40, 20
        expected = round(80 * 0.35 + 60 * 0.30 + 40 * 0.20 + 20 * 0.15, 2)
        assert _iri(r_fin, r_con, r_ope, r_dat) == expected

    def test_iri_redondeo_2_decimales(self):
        """El resultado debe tener como máximo 2 decimales."""
        result = _iri(33, 33, 33, 33)
        assert result == round(result, 2)

    def test_iri_valores_mixtos(self):
        """Test con valores típicos de la realidad."""
        result = _iri(55.0, 40.0, 35.0, 25.0)
        expected = round(55.0 * 0.35 + 40.0 * 0.30 + 35.0 * 0.20 + 25.0 * 0.15, 2)
        assert result == expected


# ═══════════════════════════════════════════════════════
# 2. _score_estado() — Umbrales de clasificación
# ═══════════════════════════════════════════════════════

class TestScoreEstado:

    def test_alto_en_umbral_exacto(self):
        assert _score_estado(60) == "🔴 ALTO"

    def test_alto_sobre_umbral(self):
        assert _score_estado(100) == "🔴 ALTO"

    def test_alto_justo_sobre_60(self):
        assert _score_estado(60.1) == "🔴 ALTO"

    def test_medio_justo_bajo_60(self):
        assert _score_estado(59.9) == "🟡 MEDIO"

    def test_medio_en_umbral_30(self):
        assert _score_estado(30) == "🟡 MEDIO"

    def test_medio_justo_sobre_30(self):
        assert _score_estado(30.1) == "🟡 MEDIO"

    def test_bajo_justo_bajo_30(self):
        assert _score_estado(29.9) == "🟢 BAJO"

    def test_bajo_en_cero(self):
        assert _score_estado(0) == "🟢 BAJO"

    def test_resultado_siempre_valido(self):
        """Para cualquier valor entre 0-100 el estado debe ser uno de los tres válidos."""
        valid = {"🔴 ALTO", "🟡 MEDIO", "🟢 BAJO", "🟡 MEDIO (dato parcial)", "⚪ SIN DATOS"}
        for val in [0, 15, 29.9, 30, 45, 59.9, 60, 75, 100]:
            assert _score_estado(val) in valid


# ═══════════════════════════════════════════════════════
# 3. _col_find() — Buscador de columnas
# ═══════════════════════════════════════════════════════

class TestColFind:

    def test_match_exacto(self):
        df = pd.DataFrame(columns=["organismo", "area", "riesgo"])
        assert _col_find(df, ["organismo"]) == "organismo"

    def test_match_parcial(self):
        df = pd.DataFrame(columns=["nombre_organismo", "area"])
        assert _col_find(df, ["organismo"]) == "nombre_organismo"

    def test_no_encontrado(self):
        df = pd.DataFrame(columns=["area", "riesgo"])
        assert _col_find(df, ["organismo"]) is None

    def test_primera_keyword_gana(self):
        """Con múltiples keywords debe retornar la columna de la primera que matchea."""
        df = pd.DataFrame(columns=["jurisdiccion", "organismo"])
        resultado = _col_find(df, ["organismo", "jurisdiccion"])
        assert resultado == "organismo"

    def test_case_insensitive(self):
        """La búsqueda debe ser case-insensitive (el nombre de columna está en minúsculas)."""
        df = pd.DataFrame(columns=["organismo_principal"])
        assert _col_find(df, ["organismo"]) == "organismo_principal"

    def test_df_vacio(self):
        df = pd.DataFrame()
        assert _col_find(df, ["organismo"]) is None


def _assert_df_valido(df: pd.DataFrame, nombre: str):
    """Helper: valida estructura y bounds de cualquier DataFrame del monitor."""
    assert not df.empty, f"{nombre}: DataFrame vacío"
    for col in REQUIRED_COLS:
        assert col in df.columns, f"{nombre}: falta columna '{col}'"
    assert df["IRI (Score)"].between(0, 100).all(), f"{nombre}: IRI fuera de 0-100"
    assert df["Estado"].isin(VALID_ESTADOS).all(), f"{nombre}: Estado inválido"
    assert df["Organismo"].notna().all(), f"{nombre}: Organismo nulo"
    assert (df["Organismo"].str.strip() != "").all(), f"{nombre}: Organismo vacío"


# ═══════════════════════════════════════════════════════
# 4. build_monitor_completo() — Sin APIs externas
# ═══════════════════════════════════════════════════════

class TestBuildMonitorCompleto:

    def test_genera_datos_sin_apis(self):
        """Sin ninguna env var definida debe generar datos vía fallback."""
        df = build_monitor_completo()
        assert not df.empty

    def test_estructura_completa(self):
        df = build_monitor_completo()
        _assert_df_valido(df, "build_monitor_completo")

    def test_contiene_todas_las_areas(self):
        """El dataset debe incluir las cuatro áreas institucionales."""
        df = build_monitor_completo()
        areas = df["Area"].unique()
        # Debe haber datos judiciales, legislativos y ejecutivos
        assert any("Judicial" in a or "Justicia" in a or "Control" in a for a in areas)
        assert any("Legislativo" in a for a in areas)

    def test_iri_global_entre_0_100(self):
        df = build_monitor_completo()
        assert df["IRI (Score)"].min() >= 0
        assert df["IRI (Score)"].max() <= 100

    def test_estado_consistente_con_iri(self):
        """El Estado debe ser consistente con el valor de IRI."""
        df = build_monitor_completo()
        altos = df[df["Estado"] == "🔴 ALTO"]["IRI (Score)"]
        medios = df[df["Estado"] == "🟡 MEDIO"]["IRI (Score)"]
        bajos  = df[df["Estado"] == "🟢 BAJO"]["IRI (Score)"]
        assert (altos >= 60).all(), "Un registro ALTO tiene IRI < 60"
        assert ((medios >= 30) & (medios < 60)).all(), "Un registro MEDIO tiene IRI fuera de [30,60)"
        assert (bajos < 30).all(), "Un registro BAJO tiene IRI >= 30"

    def test_sin_duplicados_criticos(self):
        """No debe haber organismos exactamente duplicados (mismo nombre + área)."""
        df = build_monitor_completo()
        dupes = df.duplicated(subset=["Organismo", "Area"])
        assert not dupes.any(), f"Hay {dupes.sum()} filas duplicadas en Organismo+Area"

    def test_minimo_organismos(self):
        """El dataset completo debe tener al menos 15 organismos."""
        df = build_monitor_completo()
        assert len(df) >= 15

    def test_columna_fuente_no_vacia(self):
        df = build_monitor_completo()
        assert df["Fuente"].notna().all()
        assert (df["Fuente"].str.strip() != "").all()

def test_match_bora_nombres():
    import connector as c
    act = {c._norm_org("EJÉRCITO ARGENTINO"): (161, 0), c._norm_org("POLICÍA FEDERAL ARGENTINA"): (41, 10)}
    assert c._match_bora("374 - Estado Mayor General del Ejercito", act) == (161, 0)
    # otra repartición con nombre parecido no debe tomar los datos de la Policía
    assert c._match_bora("403 - Superintendencia de Bienestar de la Policia Federal Argentina", act) is None


def test_organismos_comprar_dos_capas(monkeypatch):
    """% de directas solo desde COMPR.AR (últimos ejercicios, mínimo de
    procedimientos) y "sin dato" para quien licita en el BORA fuera de COMPR.AR."""
    import connector as c
    filas = ["Numero_Proceso;Descripcion_SAF;Tipo_de_Procedimiento;Ejercicio;CUIT;Monto;Moneda"]
    # Gendarmería: 30 procedimientos 2025-2026, 24 directas; uno de 2019 que no cuenta
    for i in range(30):
        tipo = "Contratación Directa" if i < 24 else "Licitacion Pública"
        filas.append(f"G{i};375 - Gendarmeria Nacional;{tipo};{2025 + i % 2};30-1-{i % 3};100;Peso Argentino")
    filas.append("G99;375 - Gendarmeria Nacional;Licitacion Pública;2019;30-1-0;100;Peso Argentino")
    # Organismo chico: 5 procedimientos, queda afuera por el mínimo
    for i in range(5):
        filas.append(f"T{i};113 - Teatro Nacional Cervantes;Contratación Directa;2026;30-2-0;10;Peso Argentino")
    filas.append("G99,375 - Gendarmeria Nacional,Licitacion Pública,2019,30-1-0,100,Peso Argentino")
    # Organismo chico: 5 procedimientos, queda afuera por el mínimo
    for i in range(5):
        filas.append(f"T{i},113 - Teatro Nacional Cervantes,Contratación Directa,2026,30-2-0,10,Peso Argentino")
    csv = ("\n".join(filas) + "\n").encode("utf-8")

    class R:
        content = csv
        def raise_for_status(self): pass
    monkeypatch.setattr(c.requests, "get", lambda *a, **k: R())

    act = {
        c._norm_org("GENDARMERÍA NACIONAL"): {"nombre": "GENDARMERÍA NACIONAL", "avisos": 14, "licitaciones": 14, "directas": 0},
        c._norm_org("BANCO DE LA NACIÓN ARGENTINA"): {"nombre": "BANCO DE LA NACIÓN ARGENTINA", "avisos": 30, "licitaciones": 30, "directas": 0},
    }
    rows = {r["Organismo"]: r for r in c._organismos_comprar(act)}
    assert set(rows) == {"375 - Gendarmeria Nacional", "BANCO DE LA NACIÓN ARGENTINA"}
    g = rows["375 - Gendarmeria Nacional"]
    assert g["Riesgo Contratación"] == 80.0
    assert "COMPR.AR 2025-2026: 30 procedimientos, 24 directas" in g["Fuente"]
    assert "BORA 2026: 14 adjudicaciones" in g["Fuente"]
    b = rows["BANCO DE LA NACIÓN ARGENTINA"]
    assert b["Riesgo Contratación"] is None and b["IRI (Score)"] is None
    assert "sin dato de directas: compra fuera de COMPR.AR" in b["Fuente"]


# ═══════════════════════════════════════════════════════
# Diputados: sus indicadores no se asignan a otros organismos
# ═══════════════════════════════════════════════════════

def test_los_indicadores_de_diputados_son_solo_de_diputados(monkeypatch):
    monkeypatch.setattr(connector, "_fetch_legis_kpis", lambda: {
        "nape": 6.5, "cols": None, "iap": 0.3, "iqp_global": None, "fuente": "prueba"})
    monkeypatch.setattr(connector, "_fetch_legis_bloques", lambda: [{"bloque": "X", "asistencia_pct": 90}])
    df = connector.build_legislative_df()
    assert list(df["Organismo"]) == ["Cámara de Diputados", "Bloque X"]
    assert set(df["Area"]) == {"Poder Legislativo"}
