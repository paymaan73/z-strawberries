// The API reference page (/docs): reads /openapi.json and renders every operation with its
// parameters, body fields, responses, code samples (curl, JavaScript, Python) and a form to
// call it. No outside scripts or fonts: the page works without internet access.
(function () {
  "use strict";

  var spec = null;
  var METHODS = ["get", "post", "put", "delete", "patch"];
  var STORE = { key: "zs_docs_key", project: "zs_docs_project", lang: "zs_docs_lang" };
  var lang = localStorage.getItem(STORE.lang) || "curl";

  // ---- small helpers ----------------------------------------------------------------------
  function el(tag, attrs, children) {
    var node = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) {
      if (k === "text") node.textContent = attrs[k];
      else if (k === "html") node.innerHTML = attrs[k];
      else if (k.indexOf("on") === 0) node.addEventListener(k.slice(2), attrs[k]);
      else node.setAttribute(k, attrs[k]);
    });
    (children || []).forEach(function (c) {
      if (c == null) return;
      node.appendChild(typeof c === "string" ? document.createTextNode(c) : c);
    });
    return node;
  }
  function esc(s) {
    return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
  }
  // Inline markdown: `code`, **bold**, [text](url).
  function inline(s) {
    return esc(s)
      .replace(/`([^`]+)`/g, "<code>$1</code>")
      .replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>")
      .replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, '<a href="$2">$1</a>');
  }
  // Block markdown: ## headings, - lists and paragraphs.
  function markdown(text) {
    var out = [], list = null, para = [];
    function flush() {
      if (para.length) { out.push("<p>" + inline(para.join(" ")) + "</p>"); para = []; }
      if (list) { out.push("<ul>" + list.join("") + "</ul>"); list = null; }
    }
    String(text || "").split("\n").forEach(function (line) {
      var t = line.trim();
      if (!t) { flush(); return; }
      var h = /^(#{2,4})\s+(.*)$/.exec(t);
      if (h) { flush(); out.push("<h2 id=\"" + slug("intro-" + h[2]) + "\">" + inline(h[2]) + "</h2>"); return; }
      if (/^[-*]\s+/.test(t)) {
        if (para.length) { out.push("<p>" + inline(para.join(" ")) + "</p>"); para = []; }
        list = list || [];
        list.push("<li>" + inline(t.replace(/^[-*]\s+/, "")) + "</li>");
        return;
      }
      if (list) { out.push("<ul>" + list.join("") + "</ul>"); list = null; }
      para.push(t);
    });
    flush();
    return out.join("");
  }
  function slug(s) { return String(s).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, ""); }
  function refName(ref) { return ref.split("/").pop(); }
  function resolve(s) {
    var seen = 0;
    while (s && s.$ref && seen++ < 10) s = spec.components.schemas[refName(s.$ref)] || {};
    return s || {};
  }
  function resolveResponse(r) { return r && r.$ref ? spec.components.responses[refName(r.$ref)] : r; }

  // The schema without "null": optional fields are written as [type, null] or anyOf with null.
  function unwrap(s) {
    if (!s) return { schema: {}, nullable: false };
    if (s.anyOf) {
      var rest = s.anyOf.filter(function (x) { return x.type !== "null"; });
      if (rest.length === 1) return { schema: rest[0], nullable: rest.length < s.anyOf.length };
    }
    if (Array.isArray(s.type)) {
      var types = s.type.filter(function (t) { return t !== "null"; });
      var copy = Object.assign({}, s, { type: types.length === 1 ? types[0] : types });
      return { schema: copy, nullable: types.length < s.type.length };
    }
    return { schema: s, nullable: false };
  }
  function typeName(s) {
    var u = unwrap(s).schema;
    if (u.$ref) {
      var r = resolve(u);
      return r.enum ? "enum" : refName(u.$ref);
    }
    if (u.type === "array") return "array of " + typeName(u.items || {});
    if (u.type === "object" && u.additionalProperties) return "map of " + typeName(u.additionalProperties);
    if (u.type === "integer") return u.format === "int64" ? "integer (64-bit)" : "integer";
    return Array.isArray(u.type) ? u.type.join(" | ") : (u.type || "any");
  }

  // Realistic values for common field names, so examples read like real answers.
  var NOW = 1765720800000;
  var NAMED = {
    id: "9f1c2e7a-3b4d-4c1e-8a2f-5d6e7f8a9b0c", jobId: "9f1c2e7a-3b4d-4c1e-8a2f-5d6e7f8a9b0c",
    parentId: null, queue: "emails", handler: "send_email", name: "emails", title: "Web shop",
    key: "app-7", error: null, errorCode: null, cron: null, runAt: null, everySeconds: null,
    timeZone: null, idempotencyKey: null, runAtLocal: null, delaySeconds: null,
    createdAt: NOW, updatedAt: NOW, startedAt: NOW, at: NOW, time: NOW, finishedAt: NOW + 412,
    status: "Enqueued", attempts: 1, progress: 0, message: "Succeeded: after 1 attempt(s)", node: "n1", leader: "n1",
    project: "shop", topic: "user_signed_up", subscriber: "welcome", line: "jobs --status Failed",
    output: "ID        QUEUE   HANDLER     STATUS", exitCode: 0, version: "0.1.0", partitions: 4,
    capacity: null, maxAttempts: 3, backoffMs: 1000, timeoutSeconds: 300, keyField: "app_id"
  };

  // An example value for a schema: its example, else one made from its fields.
  function sample(s, depth, field) {
    depth = depth || 0;
    if (depth > 0 && field && Object.prototype.hasOwnProperty.call(NAMED, field)) return NAMED[field];
    var u = unwrap(s).schema;
    if (u.example !== undefined) return u.example;
    if (u.$ref) {
      var r = resolve(u);
      if (r.example !== undefined) return r.example;
      return sample(r, depth + 1, field);
    }
    if (u.enum) return u.enum[0];
    if (u.default !== undefined && u.default !== null && depth > 0) return u.default;
    switch (u.type) {
      case "string": return field ? field.replace(/([A-Z])/g, "_$1").toLowerCase() : "text";
      case "integer": return u.format === "int64" ? 1765000000000 : 1;
      case "number": return 1.5;
      case "boolean": return true;
      case "array": return depth > 3 ? [] : [sample(u.items || {}, depth + 1)];
      case undefined: return null;
      case "object":
        if (u.additionalProperties && !Object.keys(u.properties || {}).length)
          return field === "payload" ? { to: "sara@example.com", app_id: "7" } : {};
        if (depth > 3) return {};
        var o = {};
        ordered(u).forEach(function (k) { o[k] = sample(u.properties[k], depth + 1, k); });
        return o;
      default: return null;
    }
  }
  // Required fields first, then the others in the order the server lists them.
  function ordered(s) {
    var props = Object.keys(s.properties || {});
    var req = s.required || [];
    return req.filter(function (k) { return props.indexOf(k) >= 0; })
      .concat(props.filter(function (k) { return req.indexOf(k) < 0; }));
  }

  function highlight(json) {
    return esc(json)
      .replace(/(&quot;[^&]*?&quot;)(\s*:)/g, '<span class="k">$1</span>$2')
      .replace(/(:\s*)(&quot;.*?&quot;)/g, '$1<span class="s">$2</span>')
      .replace(/(:\s*|\[\s*|,\s*)(-?\d+(?:\.\d+)?|true|false|null)(?=[\s,\]}])/g, '$1<span class="n">$2</span>');
  }

  // ---- settings: API key and project ------------------------------------------------------
  var keyInput = document.getElementById("key");
  var projectInput = document.getElementById("project");
  keyInput.value = localStorage.getItem(STORE.key) || "";
  projectInput.value = localStorage.getItem(STORE.project) || "";
  keyInput.addEventListener("change", function () { localStorage.setItem(STORE.key, keyInput.value.trim()); });
  projectInput.addEventListener("change", function () {
    localStorage.setItem(STORE.project, projectInput.value.trim());
    rerenderSamples();
  });

  // ---- operations ------------------------------------------------------------------------
  function operations() {
    var ops = [];
    Object.keys(spec.paths).forEach(function (path) {
      METHODS.forEach(function (m) {
        var op = spec.paths[path][m];
        if (op) ops.push({ path: path, method: m, op: op, id: op.operationId || slug(m + " " + path) });
      });
    });
    return ops;
  }

  function fieldList(schema, depth) {
    var s = resolve(unwrap(schema).schema);
    var ul = el("ul", { class: "fields" });
    ordered(s).forEach(function (name) {
      var prop = s.properties[name];
      var u = unwrap(prop).schema;
      var target = u.$ref ? resolve(u) : (u.type === "array" && u.items ? resolve(u.items) : null);
      var li = el("li", {}, [
        el("span", { class: "name", text: name }),
        el("span", { class: "type", text: typeName(prop) }),
        (s.required || []).indexOf(name) >= 0 ? el("span", { class: "req", text: "required" }) : null
      ]);
      var text = prop.description || u.description;
      if (text) li.appendChild(el("div", { class: "text", html: inline(text) }));
      var en = (target && target.enum) || u.enum;
      if (en) li.appendChild(el("div", { class: "enum", html: "One of " + en.map(function (v) { return "<code>" + esc(v) + "</code>"; }).join(" ") }));
      if (target && target.properties && Object.keys(target.properties).length && depth < 2) {
        var nested = el("div", { class: "nested" }, [fieldList(target, depth + 1)]);
        li.appendChild(nested);
      }
      ul.appendChild(li);
    });
    return ul;
  }

  function bodySchema(op) {
    var c = op.requestBody && op.requestBody.content;
    return c && c["application/json"] && c["application/json"].schema;
  }
  function okSchema(op) {
    var r = resolveResponse(op.responses && (op.responses["200"] || op.responses["201"]));
    var c = r && r.content;
    if (!c) return null;
    var type = Object.keys(c)[0];
    return { type: type, schema: c[type].schema, example: c[type].example };
  }

  // ---- code samples ----------------------------------------------------------------------
  function exampleUrl(o) {
    var path = o.path.replace(/\{([^}]+)\}/g, function (_, n) {
      return n === "id" ? "9f1c2e7a-3b4d-4c1e-8a2f-5d6e7f8a9b0c" : n === "project" ? "shop" : n === "name" ? "signups" : n === "subscriber" ? "welcome" : n;
    });
    var q = (o.op.parameters || []).filter(function (p) { return p.in === "query" && p.required; })
      .map(function (p) { return p.name + "=" + encodeURIComponent(p.name === "confirm" ? "shop" : "value"); });
    return location.origin + path + (q.length ? "?" + q.join("&") : "");
  }
  function samples(o) {
    var url = exampleUrl(o), m = o.method.toUpperCase();
    var body = bodySchema(o.op) ? JSON.stringify(sample(bodySchema(o.op)), null, 2) : null;
    var project = projectInput.value.trim();
    var curl = "curl" + (m === "GET" ? "" : " -X " + m) + " " + url;
    curl += " \\\n  -H \"Authorization: Bearer $ZSTRAWBERRIES_API_KEY\"";
    if (project) curl += " \\\n  -H \"X-Project: " + project + "\"";
    if (body) curl += " \\\n  -H \"Content-Type: application/json\" \\\n  -d '" + body.replace(/\n/g, "\n  ") + "'";
    var js = "const res = await fetch(\"" + url + "\", {\n  method: \"" + m + "\",\n  headers: {\n" +
      "    Authorization: `Bearer ${process.env.ZSTRAWBERRIES_API_KEY}`," +
      (project ? "\n    \"X-Project\": \"" + project + "\"," : "") +
      (body ? "\n    \"Content-Type\": \"application/json\"," : "") + "\n  }," +
      (body ? "\n  body: JSON.stringify(" + body.replace(/\n/g, "\n  ") + ")," : "") +
      "\n});\nconst data = await res.json();";
    var py = "import os, requests\n\nres = requests." + o.method + "(\n    \"" + url + "\",\n" +
      "    headers={\"Authorization\": \"Bearer \" + os.environ[\"ZSTRAWBERRIES_API_KEY\"]" +
      (project ? ", \"X-Project\": \"" + project + "\"" : "") + "},\n" +
      (body ? "    json=" + body.replace(/\btrue\b/g, "True").replace(/\bfalse\b/g, "False").replace(/\bnull\b/g, "None").replace(/\n/g, "\n    ") + ",\n" : "") +
      ")\ndata = res.json()";
    return { curl: curl, javascript: js, python: py };
  }

  var samplePanels = [];
  function requestPanel(o) {
    var pre = el("pre");
    var tabs = ["curl", "javascript", "python"];
    var buttons = tabs.map(function (t) {
      return el("button", { type: "button", text: t === "javascript" ? "JavaScript" : t === "python" ? "Python" : "curl",
        onclick: function () { lang = t; localStorage.setItem(STORE.lang, t); rerenderSamples(); } });
    });
    var copy = el("button", { type: "button", text: "Copy", onclick: function () {
      navigator.clipboard && navigator.clipboard.writeText(pre.textContent);
      copy.textContent = "Copied"; setTimeout(function () { copy.textContent = "Copy"; }, 1200);
    } });
    var panel = el("div", { class: "panel" }, [
      el("header", {}, [el("span", { class: "grow", text: "Request" })].concat(buttons).concat([copy])), pre]);
    function render() {
      pre.textContent = samples(o)[lang];
      buttons.forEach(function (b, i) { b.className = tabs[i] === lang ? "on" : ""; });
    }
    render();
    samplePanels.push(render);
    return panel;
  }
  function rerenderSamples() { samplePanels.forEach(function (f) { f(); }); }

  function responsePanel(o) {
    var ok = okSchema(o.op);
    if (!ok) return null;
    var text;
    if (ok.type === "application/json") text = highlight(JSON.stringify(ok.example !== undefined ? ok.example : sample(ok.schema), null, 2));
    else if (ok.type === "text/event-stream") text = esc("event: timeline\ndata: " + JSON.stringify(sample(ok.schema)));
    else text = esc("# HELP zs_jobs_enqueued_total Jobs enqueued\n# TYPE zs_jobs_enqueued_total counter\nzs_jobs_enqueued_total{queue=\"emails\"} 42");
    return el("div", { class: "panel" }, [
      el("header", {}, [el("span", { class: "grow", text: "Response  200  " + ok.type })]),
      el("pre", { html: text })]);
  }

  // ---- try it ----------------------------------------------------------------------------
  function tryPanel(o) {
    var params = (o.op.parameters || []).filter(function (p) { return p.in === "path" || p.in === "query"; });
    var inputs = {};
    var box = el("div", { class: "try" }, [el("h6", { text: "Try it on this server" })]);
    params.forEach(function (p) {
      var input = el("input", { placeholder: p.required ? "required" : "optional", spellcheck: "false" });
      inputs[p.name] = { p: p, input: input };
      box.appendChild(el("div", { class: "row" }, [el("label", { text: p.name }), input]));
    });
    var area = null;
    if (bodySchema(o.op)) {
      area = el("textarea", { spellcheck: "false" });
      area.value = JSON.stringify(sample(bodySchema(o.op)), null, 2);
      box.appendChild(area);
    }
    var result = el("div", { class: "result" });
    var send = el("button", { class: "send", type: "button", text: "Send " + o.method.toUpperCase() + " request" });
    send.addEventListener("click", function () {
      var path = o.path, query = [];
      for (var name in inputs) {
        var v = inputs[name].input.value.trim();
        if (inputs[name].p.in === "path") path = path.replace("{" + name + "}", encodeURIComponent(v));
        else if (v) query.push(name + "=" + encodeURIComponent(v));
      }
      if (o.path === "/events") { result.innerHTML = ""; result.appendChild(el("div", { class: "line", text: "A live stream: open it with curl -N or EventSource." })); return; }
      var headers = { Accept: "application/json" };
      var key = keyInput.value.trim(), project = projectInput.value.trim();
      if (key) headers.Authorization = "Bearer " + key;
      if (project) headers["X-Project"] = project;
      var init = { method: o.method.toUpperCase(), headers: headers };
      if (area) { headers["Content-Type"] = "application/json"; init.body = area.value; }
      send.disabled = true;
      var started = Date.now();
      fetch(path + (query.length ? "?" + query.join("&") : ""), init).then(function (res) {
        return res.text().then(function (t) {
          var pretty = t;
          try { pretty = JSON.stringify(JSON.parse(t), null, 2); } catch (e) { /* not JSON */ }
          result.innerHTML = "";
          result.appendChild(el("div", { class: "line " + (res.ok ? "ok" : "err"),
            text: res.status + " " + res.statusText + "  (" + (Date.now() - started) + " ms)" }));
          result.appendChild(el("pre", { html: pretty.charAt(0) === "{" || pretty.charAt(0) === "[" ? highlight(pretty) : esc(pretty) }));
        });
      }).catch(function (e) {
        result.innerHTML = "";
        result.appendChild(el("div", { class: "line err", text: "The request failed: " + e.message }));
      }).then(function () { send.disabled = false; });
    });
    box.appendChild(send);
    box.appendChild(result);
    return box;
  }

  // ---- page ------------------------------------------------------------------------------
  function renderOp(o) {
    var op = o.op;
    var left = el("div", {}, [
      el("h3", { text: op.summary || (o.method.toUpperCase() + " " + o.path) }),
      el("div", { class: "endpoint" }, [el("span", { class: "m " + o.method, text: o.method.toUpperCase() }), el("span", { text: o.path })]),
      op.description ? el("p", { class: "desc", html: inline(op.description) }) : null
    ]);
    var params = op.parameters || [];
    if (params.length) {
      left.appendChild(el("h5", { text: "Parameters" }));
      var ul = el("ul", { class: "fields" });
      params.forEach(function (p) {
        ul.appendChild(el("li", {}, [
          el("span", { class: "name", text: p.name }),
          el("span", { class: "type", text: typeName(p.schema || {}) }),
          el("span", { class: "where", text: p.in }),
          p.required ? el("span", { class: "req", text: "required" }) : null,
          p.description ? el("div", { class: "text", html: inline(p.description) }) : null
        ]));
      });
      left.appendChild(ul);
    }
    var body = bodySchema(op);
    if (body) {
      left.appendChild(el("h5", { text: "Body" }));
      var b = resolve(unwrap(body).schema);
      if (b.properties) left.appendChild(fieldList(body, 0));
      else left.appendChild(el("p", { class: "desc", text: typeName(body) }));
    }
    var ok = okSchema(op);
    if (ok && ok.type === "application/json") {
      var u = unwrap(ok.schema).schema;
      var item = u.type === "array" ? u.items : u;
      if (item && item.$ref) {
        left.appendChild(el("h5", { text: "Returns" }));
        var name = refName(item.$ref);
        left.appendChild(el("p", { class: "desc", html: (u.type === "array" ? "A list of " : "A ") +
          "<a href=\"#object-" + slug(name) + "\">" + esc(name) + "</a> object" + (u.type === "array" ? "s." : ".") }));
      }
    }
    left.appendChild(el("h5", { text: "Responses" }));
    Object.keys(op.responses || {}).sort().forEach(function (code) {
      var r = resolveResponse(op.responses[code]) || {};
      left.appendChild(el("div", { class: "status " + (code < "400" ? "ok" : "err") }, [
        el("b", { text: code }), el("span", { html: inline(r.description || "") })]));
    });
    var right = el("div", { class: "examples" }, [requestPanel(o), responsePanel(o), tryPanel(o)]);
    return el("section", { class: "op", id: o.id, "data-search": (op.summary + " " + o.path + " " + o.method + " " + (op.description || "")).toLowerCase() }, [left, right]);
  }

  function render() {
    var main = document.getElementById("main");
    var side = document.getElementById("side");
    main.innerHTML = "";
    document.getElementById("version").textContent = "v" + spec.info.version;
    var ops = operations();

    // Introduction
    var desc = spec.info.description || "";
    var first = desc.split("\n")[0];
    var intro = el("section", { class: "intro", id: "introduction" }, [
      el("h1", { text: "API reference" }),
      el("p", { class: "lead", html: inline(first) }),
      el("div", { class: "facts" }, [
        el("div", {}, [el("b", { text: "Base URL" }), el("span", { text: location.origin })]),
        el("div", {}, [el("b", { text: "Format" }), el("span", { text: "JSON over HTTP" })]),
        el("div", {}, [el("b", { text: "Description" }), el("span", { html: "<a href=\"/openapi.json\">OpenAPI " + esc(spec.openapi) + "</a>" })])
      ]),
      el("div", { html: markdown(desc.split("\n").slice(1).join("\n")) })
    ]);
    main.appendChild(intro);

    side.querySelectorAll("h4, a").forEach(function (n) { n.remove(); });
    side.appendChild(el("h4", { text: "Getting started" }));
    side.appendChild(el("a", { href: "#introduction", text: "Introduction" }));
    intro.querySelectorAll("h2").forEach(function (h) {
      side.appendChild(el("a", { href: "#" + h.id, text: h.textContent }));
    });

    (spec.tags || []).forEach(function (tag) {
      var mine = ops.filter(function (o) { return (o.op.tags || [])[0] === tag.name; });
      if (!mine.length) return;
      var gid = "group-" + slug(tag.name);
      main.appendChild(el("section", { class: "group", id: gid }, [
        el("h2", { text: tag.name }), tag.description ? el("p", { html: inline(tag.description) }) : null]));
      side.appendChild(el("h4", { text: tag.name, "data-group": gid }));
      mine.forEach(function (o) {
        main.appendChild(renderOp(o));
        side.appendChild(el("a", { href: "#" + o.id, "data-op": o.id }, [
          el("span", { class: "m " + o.method, text: o.method === "delete" ? "DEL" : o.method.toUpperCase() }),
          el("span", { text: o.op.summary || o.path })]));
      });
    });

    // Objects
    var objects = el("section", { class: "objects", id: "objects" }, [
      el("h2", { text: "Objects" }),
      el("p", { class: "desc", text: "The JSON objects the API takes and returns." })]);
    side.appendChild(el("h4", { text: "Objects" }));
    Object.keys(spec.components.schemas).sort().forEach(function (name) {
      var s = spec.components.schemas[name];
      var id = "object-" + slug(name);
      var box = el("div", { class: "object", id: id }, [el("h3", { text: name })]);
      if (s.description) box.appendChild(el("p", { class: "desc", html: inline(s.description) }));
      if (s.enum) box.appendChild(el("div", { class: "fields" }, [el("div", { class: "enum", html: "One of " + s.enum.map(function (v) { return "<code>" + esc(v) + "</code>"; }).join(" ") })]));
      else if (s.properties && Object.keys(s.properties).length) box.appendChild(fieldList(s, 1));
      objects.appendChild(box);
      side.appendChild(el("a", { href: "#" + id, text: name, "data-object": "1" }));
    });
    main.appendChild(objects);

    watchScroll();
    if (location.hash) {
      var target = document.getElementById(location.hash.slice(1));
      if (target) target.scrollIntoView();
    }
  }

  // Highlight the operation on screen in the side bar.
  function watchScroll() {
    var links = {};
    document.querySelectorAll(".side a").forEach(function (a) { links[a.getAttribute("href").slice(1)] = a; });
    var current = null;
    var observer = new IntersectionObserver(function (entries) {
      entries.forEach(function (e) {
        if (!e.isIntersecting) return;
        var a = links[e.target.id];
        if (!a) return;
        if (current) current.classList.remove("on");
        a.classList.add("on");
        current = a;
      });
    }, { rootMargin: "-60px 0px -70% 0px" });
    document.querySelectorAll("section[id], .intro h2[id], .object[id]").forEach(function (s) { observer.observe(s); });
  }

  // Search: filters the side bar and the operations.
  document.getElementById("search").addEventListener("input", function (e) {
    var q = e.target.value.trim().toLowerCase();
    document.querySelectorAll("section.op").forEach(function (s) {
      var hit = !q || s.getAttribute("data-search").indexOf(q) >= 0;
      s.style.display = hit ? "" : "none";
      var link = document.querySelector(".side a[data-op=\"" + s.id + "\"]");
      if (link) link.classList.toggle("hidden", !hit);
    });
    document.querySelectorAll(".side a[data-object]").forEach(function (a) {
      a.classList.toggle("hidden", !!q && a.textContent.toLowerCase().indexOf(q) < 0);
    });
  });

  fetch("/openapi.json").then(function (r) { return r.json(); }).then(function (json) {
    spec = json;
    render();
  }).catch(function (e) {
    document.getElementById("main").textContent = "Could not load /openapi.json: " + e.message;
  });
})();
