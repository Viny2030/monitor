"""Un identificador repetido deja inalcanzable al segundo elemento."""
import collections
import re
from pathlib import Path

PAGINA = Path(__file__).parent.parent / "main.py"


def test_sin_identificadores_repetidos():
    # lo que arma el JavaScript reemplaza a lo que ya estaba: se mira solo el HTML
    html = re.sub(r"<script[\s\S]*?</script>", "", PAGINA.read_text(encoding="utf-8"))
    ids = re.findall(r'<[a-zA-Z][^<>]*?\sid="([A-Za-z][\w-]*)"', html)
    repetidos = [i for i, n in collections.Counter(ids).items() if n > 1]
    assert repetidos == []
