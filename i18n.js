// Idioma de la interfaz (ES/EN). El HTML se escribe en español y acá se traduce lo que
// se muestra: textos fijos (T) y textos armados con datos (R). Nombres de organismos,
// programas, proveedores y demás datos no están en el diccionario y quedan como vienen.
// Un texto nuevo en español queda sin traducir hasta agregarlo al diccionario.
(() => {
  const CFG = {"excluir": "#manual-es,#manual-en", "manual": "setManualLang", "donde": "header", "enlaces": []};
  const T = {
   "Cargando…": "Loading…",
   "Cargando...": "Loading...",
   "Cargando datos...": "Loading data...",
   "Cargando datos…": "Loading data…",
   "Sin datos": "No data",
   "Sin datos.": "No data.",
   "Detalle": "Detail",
   "Estado": "Status",
   "Organismo": "Agency",
   "Organismos": "Agencies",
   "Proveedor": "Supplier",
   "Proveedores": "Suppliers",
   "Fuente": "Source",
   "Monto": "Amount",
   "Todos": "All",
   "Tipo": "Type",
   "Riesgo": "Risk",
   "Nombre": "Name",
   "Apellido": "Last name",
   "Archivo": "File",
   "Cómo funciona este sitio": "How this site works",
   "Relación con los otros sitios del ecosistema": "How this site connects to the rest of the ecosystem",
   "Argentina · Pesos (ARS)": "Argentina · Pesos (ARS)",
   "Caja de Ahorro": "Savings account",
   "Titular": "Holder",
   "Argentina · Dólares (USD)": "Argentina · US dollars (USD)",
   "Caja de Ahorro Dólares": "US dollar savings account",
   "Caja Ahorro Dólares": "US dollar savings account",
   "Caja de Ahorro en Dólares": "US dollar savings account",
   "Caja de Ahorro · Pesos": "Savings account · Pesos",
   "Caja de Ahorro · Dólares": "Savings account · US dollars",
   "Desde el Exterior (USD Wire)": "From abroad (USD wire)",
   "Banco": "Bank",
   "Beneficiario": "Beneficiary",
   "Dirección": "Address",
   "Cuenta USD": "USD account",
   "Número de cuenta": "Account number",
   "Número": "Number",
   "Investigador en economía política y fenómenos de corrupción. Doctor en Ciencias Económicas. Autor de la teoría de": "Researcher in political economy and corruption phenomena. PhD in Economics. Author of the theory of",
   "Investigador en economía política y fenómenos de corrupción. Autor de la teoría de": "Researcher in political economy and corruption phenomena. Author of the theory of",
   "Transferencia Regresiva de Ingresos": "Regressive Income Transfer",
   "y desarrollador del algoritmo aplicado al análisis de contrataciones públicas.": "and developer of the algorithm applied to the analysis of public procurement.",
   "Publicaciones en": "Published in",
   "(Emerald Publishing). Asesor en transparencia y auditoría algorítmica del gasto público.": "(Emerald Publishing). Adviser on transparency and algorithmic auditing of public spending.",
   "(Emerald Publishing) · Asesor en transparencia y auditoría algorítmica del gasto público.": "(Emerald Publishing) · Adviser on transparency and algorithmic auditing of public spending.",
   "📅 De dónde salen estos datos y cuándo se actualizaron": "📅 Where this data comes from and when it was updated",
   "todo al día": "all up to date",
   "Al día": "Up to date",
   "Atrasado": "Behind",
   "Dato": "Data",
   "Período que cubre": "Period covered",
   "Última carga": "Last load",
   "diaria": "daily",
   "manual": "manual",
   "Que el sitio se haya actualizado hoy no significa que el dato sea de hoy: la columna “Período que cubre” dice a qué fecha corresponde.": "A site updated today does not mean the data is from today: the “Period covered” column shows the date it refers to.",
   "📊 Dashboard": "📊 Dashboard",
   "📖 Manual": "📖 Manual",
   "📘 Manual": "📘 Manual",
   "Administración Central": "Central administration",
   "Poder Judicial — Nacional": "Judiciary — National",
   "Poder Judicial — Federal": "Judiciary — Federal",
   "Poder Legislativo": "Legislature",
   "Monitor de Riesgo Institucional (IRI)": "Institutional Risk Monitor (IRI)",
   "Argentina · Semaforo de integridad publica · v2.0": "Argentina · Public integrity traffic light · v2.0",
   "💚 Apoyar": "💚 Support",
   "↺ Actualizar": "↺ Refresh",
   "Fecha de los datos no disponible": "Data date not available",
   "👤 Sobre el Autor": "👤 About the author",
   "🕸️ Grafo": "🕸️ Graph",
   "Organismos monitoreados": "Agencies monitored",
   "IRI Promedio (0-100)": "Average IRI (0-100)",
   "🔴 Alto riesgo (IRI ≥60)": "🔴 High risk (IRI ≥60)",
   "🟡 Riesgo medio (IRI 30-59 o dato parcial)": "🟡 Medium risk (IRI 30-59 or partial data)",
   "🟢 Bajo riesgo (IRI <30)": "🟢 Low risk (IRI <30)",
   "⚪ Sin datos (no se calcula IRI)": "⚪ No data (IRI not computed)",
   "Riesgo medio": "Medium risk",
   "Bajo riesgo": "Low risk",
   "Alto riesgo": "High risk",
   "Distribucion por nivel de riesgo": "Distribution by risk level",
   "IRI promedio por area institucional": "Average IRI by institutional area",
   "IRI Promedio": "Average IRI",
   "📊 Score IRI por Organismo (top 30 de mayor riesgo)": "📊 IRI score by agency (top 30 highest risk)",
   "Score IRI (0-100)": "IRI score (0-100)",
   "📋 Tabla de Organismos": "📋 Agency table",
   "Todas las areas": "All areas",
   "Todos los estados": "All statuses",
   "🔴 ALTO": "🔴 HIGH",
   "🟡 MEDIO": "🟡 MEDIUM",
   "🟢 BAJO": "🟢 LOW",
   "ALTO": "HIGH",
   "MEDIO": "MEDIUM",
   "BAJO": "LOW",
   "SIN DATOS": "NO DATA",
   "Area institucional": "Institutional area",
   "Score IRI": "IRI score",
   "Riesgo Financiero": "Financial risk",
   "Riesgo Contratacion": "Procurement risk",
   "Riesgo Operativo": "Operational risk",
   "Riesgo Datos": "Data risk",
   "🔍 Buscar organismo...": "🔍 Search agency...",
   "= Financiero x35% + Contratacion x30% + Operativo x20% + Datos x15%. Si un componente no tiene dato (s/d) se excluye y se reponderan los demás.": "= Financial x35% + Procurement x30% + Operational x20% + Data x15%. A component with no data (s/d) is excluded and the rest are reweighted.",
   "ℹ️ Que mide cada dimension del IRI": "ℹ️ What each IRI dimension measures",
   "El": "The",
   "Indice de Riesgo Institucional (IRI)": "Institutional Risk Index (IRI)",
   "es un score compuesto (0-100) que agrega cuatro dimensiones de riesgo:": "is a composite score (0-100) that combines four dimensions of risk:",
   "Financiero 35%": "Financial 35%",
   "Contratacion 30%": "Procurement 30%",
   "Operativo 20%": "Operational 20%",
   "Datos 15%": "Data 15%",
   "Irregularidades en presupuesto, ejecucion del gasto y contratos.": "Irregularities in budget, spending execution and contracts.",
   "Proporcion de contrataciones directas vs licitaciones publicas.": "Share of direct awards versus public tenders.",
   "Mora procesal, inasistencia legislativa, participation_pct senadores.": "Court backlog, legislative absenteeism, senators' participation rate.",
   "Accesibilidad documental, calidad de datos abiertos.": "Access to documents, quality of open data.",
   "✅ Dato real": "✅ Real data",
   "= proviene de repo especializado": "= comes from a specialised repository",
   "⚠️ Sintetico": "⚠️ Synthetic",
   "⚠️ Sintético": "⚠️ Synthetic",
   "= generado con seed fija": "= generated with a fixed seed",
   "🔎 Fuentes de datos": "🔎 Data sources",
   "organismos": "agencies",
   "✅ Judicial": "✅ Judiciary",
   "✅ Legislativo": "✅ Legislature",
   "⚪ BORA (fuera de COMPR.AR)": "⚪ BORA (outside COMPR.AR)",
   "✅ Senado (partidos)": "✅ Senate (parties)",
   "✅ Senado (nómina)": "✅ Senate (roster)",
   "🕸️ Grafo organismo ↔ principales proveedores (COMPR.AR": "🕸️ Graph: agency ↔ main suppliers (COMPR.AR",
   "Proveedores por organismo": "Suppliers per agency",
   "3 principales": "Top 3",
   "5 principales": "Top 5",
   "10 principales": "Top 10",
   "Solo proveedores de varios organismos": "Only suppliers to several agencies",
   "Vínculos": "Links",
   "Proveedores compartidos": "Shared suppliers",
   "Organismo (tamaño: monto adjudicado)": "Agency (size: awarded amount)",
   "Proveedor de un organismo": "Supplier to one agency",
   "Proveedor de varios organismos del grafo": "Supplier to several agencies in the graph",
   "Proveedores de varios organismos": "Suppliers to several agencies",
   "Vínculo con contratación directa": "Link with direct procurement",
   "Cada nodo lleva el nombre del organismo o del proveedor · Grosor: monto del vínculo": "Each node is labelled with the agency or supplier name · Width: amount of the link",
   "Hacé clic en un nodo para ver sus datos.": "Click a node to see its data.",
   "Fuente: adjudicaciones de COMPR.AR en datos.gob.ar, en pesos, de los organismos que tienen % de directas calculado. Cada organismo muestra solo sus principales proveedores por monto. Que un proveedor trabaje con muchos organismos o concentre las compras de uno es un dato descriptivo: no implica irregularidad y no entra en el IRI. Ver Manual → Grafo.": "Source: COMPR.AR awards on datos.gob.ar, in pesos, for agencies with a computed share of direct awards. Each agency shows only its main suppliers by amount. A supplier working with many agencies, or concentrating one agency's purchases, is descriptive information: it implies no irregularity and does not enter the IRI. See Manual → Graph.",
   "no se pudo cargar la biblioteca del grafo": "the graph library could not be loaded",
   "Ninguno con estos filtros.": "None with these filters.",
   "Sin datos para estos filtros.": "No data for these filters.",
   "del monto": "of the amount",
   "Organismos que le adjudicaron (en total):": "Agencies that awarded it (total):",
   "Ver sus avisos 2026 en Contratos ↗": "See its 2026 notices in Contracts ↗",
   "fuera de COMPR.AR": "outside COMPR.AR",
   "Doctor en Ciencias Económicas · Investigador en Transparencia Pública": "PhD in Economics · Researcher in Public Transparency",
   "💚 Apoyar el proyecto": "💚 Support the project",
   "Este portal es software libre y sin publicidad. Tu apoyo permite mantener los servidores activos y mejorar las herramientas de transparencia pública.": "This portal is free software with no advertising. Your support keeps the servers running and improves the public transparency tools.",
   "💲 En Pesos Argentinos (ARS)": "💲 In Argentine pesos (ARS)",
   "💵 En Dólares (USD)": "💵 In US dollars (USD)",
   "🌎 Desde el Exterior": "🌎 From abroad",
   "💚 Apoyar el Monitor IRI": "💚 Support the IRI Monitor",
   "Este portal es software libre y sin publicidad. Tu apoyo permite mantener los scrapers activos y mejorar las herramientas de transparencia.": "This portal is free software with no advertising. Your support keeps the scrapers running and improves the transparency tools.",
   "AR Pesos": "AR Pesos",
   "💵 Dólares": "💵 US dollars",
   "🌎 Exterior": "🌎 Abroad",
   "TRANSFERENCIA EN PESOS": "TRANSFER IN PESOS",
   "TRANSFERENCIA EN DÓLARES": "TRANSFER IN US DOLLARS",
   "DESDE EL EXTERIOR": "FROM ABROAD",
   "Proyecto open source ·": "Open source project ·",
   "· Datos actualizados diariamente via GitHub Actions": "· Data updated daily via GitHub Actions",
   "Nivel de riesgo segun score IRI: ALTO (>=60) | MEDIO (30-59) | BAJO (<30)": "Risk level by IRI score: HIGH (>=60) | MEDIUM (30-59) | LOW (<30)",
   "Indice de Riesgo Institucional: suma ponderada de las 4 dimensiones. Escala 0-100.": "Institutional Risk Index: weighted sum of the 4 dimensions. Scale 0-100.",
   "Riesgo Financiero (peso 35%): irregularidades presupuestarias, desvios en ejecucion del gasto, opacidad contable.": "Financial risk (weight 35%): budget irregularities, spending execution deviations, accounting opacity.",
   "Riesgo Contratacion (peso 30%): proporcion de contrataciones directas vs licitaciones, irregularidades en compras publicas.": "Procurement risk (weight 30%): share of direct awards versus tenders, irregularities in public purchasing.",
   "Riesgo Operativo (peso 20%): inasistencia legislativa, mora judicial, vacancia de cargos, clearance rate.": "Operational risk (weight 20%): legislative absenteeism, court backlog, vacant posts, clearance rate.",
   "Riesgo Datos (peso 15%): falta de transparencia, documentos inaccesibles, baja calidad de datos publicados.": "Data risk (weight 15%): lack of transparency, inaccessible documents, poor quality of published data.",
   "Repositorio de origen del dato.": "Repository the figure comes from."
  };
  const R = [
    [/^Datos del (.*)$/, 'Data as of $1'],
    [/^(\d+) de (\d+) organismos mostrados$/, '$1 of $2 agencies shown'],
    [/^en el grafo \((\d+) en total\)$/, 'in the graph ($1 in total)'],
  ];

  const originales = new WeakMap();   // nodo o elemento → texto en español
  let lang = 'es';

  function traducir(txt) {
    if (txt[0] === '[') {             // etiquetas de un gráfico, guardadas como lista
      try { return JSON.stringify(JSON.parse(txt).map(x => typeof x === 'string' ? traducir(x) : x)); } catch (e) {}
    }
    const limpio = txt.replace(/\s+/g, ' ').trim();
    if (!limpio) return txt;
    let en = Object.prototype.hasOwnProperty.call(T, limpio) ? T[limpio] : undefined;
    if (en === undefined) {
      for (const [re, por] of R) if (re.test(limpio)) { en = limpio.replace(re, por); break; }
    }
    if (en === undefined) return txt;
    return txt.match(/^\s*/)[0] + en + txt.match(/\s*$/)[0];
  }

  const fuera = el => !el || el.closest('script,style,[data-no-i18n]' + (CFG.excluir ? ',' + CFG.excluir : ''));

  function campo(obj, clave, leer, escribir) {
    const guardados = originales.get(obj) || {};
    const actual = leer();
    // Si la página reescribió el texto, ese es el nuevo original
    if (!guardados[clave] || (actual !== guardados[clave].es && actual !== guardados[clave].en))
      guardados[clave] = { es: actual, en: traducir(actual) };
    originales.set(obj, guardados);
    const nuevo = guardados[clave][lang];
    if (nuevo !== actual) escribir(nuevo);
  }

  function nodo(n) {
    if (n.nodeType === 3) {
      if (!fuera(n.parentElement)) campo(n, 'txt', () => n.nodeValue, v => { n.nodeValue = v; });
      return;
    }
    if (n.nodeType !== 1 || fuera(n)) return;
    for (const a of ['title', 'placeholder'])
      if (n.hasAttribute(a)) campo(n, a, () => n.getAttribute(a), v => n.setAttribute(a, v));
    n.childNodes.forEach(nodo);
  }

  // Los gráficos en canvas: se traducen las etiquetas antes de cada dibujo
  if (window.Chart) Chart.register({
    id: 'i18n',
    beforeUpdate(chart) {
      const d = chart.data;
      if (d.labels) campo(d, 'labels', () => JSON.stringify(d.labels), v => { d.labels = JSON.parse(v); });
      d.datasets.forEach(s => { if (s.label) campo(s, 'label', () => s.label, v => { s.label = v; }); });
    },
  });

  // Botones ES / EN: si la página no los trae, se agregan al encabezado
  function botones() {
    if (document.querySelector('.lang-btn')) return;
    const estilo = document.createElement('style');
    estilo.textContent = '.lang-switch{display:inline-flex;gap:4px;margin-left:10px;vertical-align:middle}' +
      '.lang-switch.flota{position:fixed;top:10px;right:12px;z-index:9999}' +
      '.lang-btn{background:#fff;border:1px solid #64748b;color:#334155;border-radius:6px;padding:3px 9px;font-size:11px;font-weight:600;cursor:pointer}' +
      '.lang-btn[aria-pressed=true]{background:#334155;color:#fff}';
    document.head.appendChild(estilo);
    const caja = document.createElement('div');
    caja.className = 'lang-switch';
    caja.setAttribute('data-no-i18n', '');
    caja.setAttribute('role', 'group');
    caja.setAttribute('aria-label', 'Idioma / Language');
    caja.innerHTML = '<button type="button" class="lang-btn" data-lang="es">ES</button><button type="button" class="lang-btn" data-lang="en">EN</button>';
    const donde = CFG.donde && document.querySelector(CFG.donde);
    if (!donde) caja.classList.add('flota');
    (donde || document.body).appendChild(caja);
  }

  // Los enlaces a páginas que ya son bilingües llevan el idioma elegido
  function enlaces() {
    (CFG.enlaces || []).forEach(ruta => document.querySelectorAll('a[href^="' + ruta + '"]').forEach(a => {
      const u = new URL(a.getAttribute('href'), location.href);
      if (u.pathname !== ruta) return;
      if (lang === 'en') u.searchParams.set('lang', 'en'); else u.searchParams.delete('lang');
      a.setAttribute('href', u.pathname + u.search + u.hash);
    }));
  }

  const titulo = document.title;
  function poner(nuevo) {
    lang = nuevo;
    document.documentElement.lang = nuevo;
    try { localStorage.setItem('lang', nuevo); } catch (e) {}
    nodo(document.body);
    document.title = nuevo === 'en' ? traducir(titulo) : titulo;
    document.querySelectorAll('.lang-btn').forEach(b => b.setAttribute('aria-pressed', b.dataset.lang === nuevo));
    enlaces();
    if (window.Chart) Object.values(Chart.instances).forEach(c => c.update());
    if (CFG.manual && typeof window[CFG.manual] === 'function') window[CFG.manual](nuevo);
  }

  function iniciar() {
    botones();
    new MutationObserver(cambios => {
      if (lang === 'es') return;
      for (const c of cambios) {
        if (c.type === 'childList') c.addedNodes.forEach(nodo);
        else nodo(c.target);
      }
    }).observe(document.body, { subtree: true, childList: true, characterData: true,
                                attributes: true, attributeFilter: ['title', 'placeholder'] });
    document.querySelectorAll('.lang-btn').forEach(b => b.addEventListener('click', () => poner(b.dataset.lang)));
    let inicial = new URLSearchParams(location.search).get('lang');
    if (!inicial) { try { inicial = localStorage.getItem('lang'); } catch (e) {} }
    poner(inicial === 'en' ? 'en' : 'es');
    window.ponerIdioma = poner;
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', iniciar);
  else iniciar();
})();
