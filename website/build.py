import json

LAYOUT_HTML = '''<a class="skip" href="#main">Skip to content</a>
<header class="top">
  <div class="wrap bar">
    <a class="brand" href="/"><span class="mark" aria-hidden="true"></span>Runnel</a>
    <button class="burger" type="button" aria-label="Menu" aria-expanded="false">Menu</button>
    <nav class="nav" aria-label="Main">
      <a href="/agents">Agents</a>
      <a href="/security">Your data</a>
      <a href="/rills">Rills</a>
      <a href="/recipes">Recipes</a>
      <a href="/docs">Docs</a>
      <a class="cta" href="https://github.com/runnel-stream/runnel">Get it on GitHub</a>
    </nav>
  </div>
</header>
<main id="main">
{{ page.content }}
</main>
<footer class="foot">
  <div class="wrap footgrid">
    <div>
      <a class="brand" href="/"><span class="mark" aria-hidden="true"></span>Runnel</a>
      <p class="dim">A pipeline engine for Kubernetes that an AI agent can operate. Alpha.</p>
    </div>
    <nav aria-label="Footer">
      <a href="/agents">Agents</a>
      <a href="/security">Your data</a>
      <a href="/rills">Rills</a>
      <a href="/recipes">Recipes</a>
      <a href="/docs">Docs</a>
      <a href="/compare">Compare</a>
      <a href="https://github.com/runnel-stream/runnel">GitHub</a>
      <a href="/llms.txt">llms.txt</a>
    </nav>
  </div>
</footer>'''

LAYOUT_CSS = ''':root{--bg:#0b0d10;--panel:#12161b;--line:#222a33;--text:#e6e9ee;--dim:#9aa4b2;--acc:#5ad1c0;--acc2:#f2b84b;--bad:#e07a6e;
--sans:ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace}
*{box-sizing:border-box}html{scroll-behavior:smooth}
body{margin:0;background:var(--bg);color:var(--text);font:16px/1.6 var(--sans);-webkit-font-smoothing:antialiased}
a{color:var(--acc);text-decoration:none}a:hover{text-decoration:underline}
.wrap{max-width:1080px;margin:0 auto;padding:0 24px}
.skip{position:absolute;left:-999px}.skip:focus{left:12px;top:12px;background:var(--panel);padding:8px 12px;z-index:9}
.top{position:sticky;top:0;z-index:5;background:rgba(11,13,16,.88);backdrop-filter:blur(8px);border-bottom:1px solid var(--line)}
.bar{display:flex;align-items:center;justify-content:space-between;height:60px}
.brand{display:inline-flex;align-items:center;gap:10px;color:var(--text);font-weight:650;letter-spacing:.01em}
.brand:hover{text-decoration:none}
.mark{width:18px;height:18px;border-radius:4px;background:linear-gradient(135deg,var(--acc),#2a7f8f);box-shadow:inset 0 -6px 0 rgba(0,0,0,.25)}
.nav{display:flex;align-items:center;gap:26px}.nav a{color:var(--dim);font-size:15px}.nav a:hover,.nav a.on{color:var(--text);text-decoration:none}
.nav a.cta,.btn{display:inline-block;background:var(--acc);color:#06201c;font-weight:650;padding:9px 16px;border-radius:8px;border:0;font:inherit;font-weight:650;cursor:pointer}
.nav a.cta:hover,.btn:hover{filter:brightness(1.08);text-decoration:none;color:#06201c}
.btn.ghost{background:transparent;color:var(--text);border:1px solid var(--line)}.btn.ghost:hover{border-color:var(--dim);color:var(--text)}
.burger{display:none;background:transparent;color:var(--text);border:1px solid var(--line);border-radius:8px;padding:7px 12px;font:inherit}
h1{font-size:clamp(34px,5.4vw,58px);line-height:1.06;letter-spacing:-.025em;margin:0 0 18px;font-weight:700}
h2{font-size:clamp(24px,3vw,32px);line-height:1.2;letter-spacing:-.015em;margin:0 0 12px}
h3{font-size:18px;margin:0 0 6px}
p{margin:0 0 14px}.dim{color:var(--dim)}.lead{font-size:19px;color:var(--dim);max-width:860px}
.kicker{font:600 12px/1 var(--mono);letter-spacing:.14em;text-transform:uppercase;color:var(--acc);margin:0 0 16px}
section{padding:76px 0;border-bottom:1px solid var(--line)}section.tight{padding:56px 0}
.hero{padding:92px 0 76px}.row{display:flex;gap:12px;flex-wrap:wrap;margin-top:26px}
.grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:18px;margin-top:30px}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:18px;margin-top:30px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:22px}
.card p:last-child{margin:0}.card .fact{font:500 13px/1.5 var(--mono);color:var(--acc2);margin-top:12px}
pre{margin:0;background:#080a0c;border:1px solid var(--line);border-radius:12px;padding:18px;overflow:auto;font:13px/1.6 var(--mono);color:#cfd6df}
code{font-family:var(--mono);font-size:.92em;background:#161b21;border:1px solid var(--line);border-radius:5px;padding:1px 5px}
pre code{background:none;border:0;padding:0}
.k{color:var(--acc)}.c{color:#6b7684}.s{color:var(--acc2)}
.chat{display:flex;flex-direction:column;gap:10px}.msg{border:1px solid var(--line);border-radius:12px;padding:12px 14px;background:var(--panel);font-size:14.5px}
.msg b{display:block;font:600 11px/1 var(--mono);letter-spacing:.12em;text-transform:uppercase;color:var(--dim);margin-bottom:6px}
.msg.tool{font:12.5px/1.55 var(--mono);color:#b9c3cf;background:#080a0c}
table{width:100%;border-collapse:collapse;font-size:14.5px;margin-top:26px}
th,td{text-align:left;padding:12px 14px;border-bottom:1px solid var(--line);vertical-align:top}
th{font:600 12px/1.2 var(--mono);letter-spacing:.08em;text-transform:uppercase;color:var(--dim)}
td.y{color:var(--acc)}td.n{color:var(--dim)}td.us{background:rgba(90,209,192,.05)}
.tablewrap{overflow-x:auto}
ul.plain{list-style:none;padding:0;margin:0}ul.plain li{padding:9px 0 9px 22px;position:relative;border-bottom:1px solid var(--line)}
ul.plain li:before{content:"";position:absolute;left:2px;top:19px;width:8px;height:2px;background:var(--acc)}
ul.plain.no li:before{background:var(--bad)}
.md h2{font-size:22px;margin:38px 0 12px}.md h3{font-size:17px;margin:26px 0 8px}.md ol{padding-left:22px;margin:0 0 14px}.md td code,.md th code{white-space:nowrap}.md h2:first-child{margin-top:0}.md ul{padding-left:20px;margin:0 0 14px}.md li{margin:6px 0}.md table{margin:10px 0 18px}.md pre{margin:0 0 16px}.md{max-width:820px}
.terms{display:grid;grid-template-columns:1fr 1fr;gap:18px;margin-top:30px}@media(max-width:900px){.terms{grid-template-columns:1fr}}.term{background:#080a0c;border:1px solid var(--line);border-radius:12px;overflow:hidden;transition:opacity .4s}.term.idle{opacity:.45}.tbar{display:flex;align-items:center;gap:7px;padding:10px 14px;border-bottom:1px solid var(--line);background:var(--panel)}.tbar i{width:10px;height:10px;border-radius:50%;background:var(--line)}.tbar b{margin-left:8px;font:600 12px/1 var(--mono);color:var(--dim)}.tbody{height:524px;overflow-y:auto;padding:16px 18px;font:13px/1.65 var(--mono);color:#cfd6df;scrollbar-width:none}.tbody::-webkit-scrollbar{display:none}.tl{white-space:pre-wrap;word-break:break-word;min-height:1.65em}.tl.hid{display:none}.tl.cur .tx:after{content:'';display:inline-block;width:7px;height:1.05em;margin-left:2px;vertical-align:text-bottom;background:var(--acc)}.tp{color:var(--acc)}.td{color:var(--acc2)}.tc{color:var(--dim)}.t-out,.t-slow,.t-more{color:var(--dim)}.t-more{padding-left:4ch}.t-cmd,.t-ask,.t-say{color:var(--text)}.t-tool{color:#cfd6df}.replay{background:transparent;color:var(--acc);border:0;padding:0;font:inherit;cursor:pointer;text-decoration:underline}\n.graphwrap{overflow-x:auto;margin-top:18px;padding-bottom:4px}.graph{display:block;max-width:none}\n.graph .node{fill:var(--panel);stroke:var(--line);stroke-width:1.2}.graph .edge{fill:none;stroke:var(--acc);stroke-width:1.6;opacity:.75}.graph .dot{fill:var(--acc)}\n.graph .id{font:600 14px var(--sans,Inter,system-ui,sans-serif);fill:var(--text)}.graph .rill{font:12px var(--mono);fill:var(--acc2)}.graph .ver{fill:var(--dim)}\na.card{display:block;color:inherit}a.card:hover{text-decoration:none;border-color:var(--acc)}.pills{display:flex;gap:8px;flex-wrap:wrap;margin-top:18px}
.pill{display:inline-block;font:600 11px/1 var(--mono);letter-spacing:.08em;text-transform:uppercase;padding:5px 8px;border-radius:999px;border:1px solid var(--line);color:var(--dim)}
.note{border-left:2px solid var(--acc2);padding:4px 0 4px 16px;color:var(--dim);max-width:720px}
form.access{display:grid;gap:14px;max-width:520px}form.access label{display:block;font-size:14px;color:var(--dim);margin-bottom:6px}
form.access input,form.access textarea{width:100%;background:#080a0c;border:1px solid var(--line);border-radius:8px;color:var(--text);padding:11px 12px;font:inherit}
form.access textarea{min-height:96px;resize:vertical}form.access input:focus,form.access textarea:focus{outline:2px solid var(--acc);outline-offset:1px;border-color:transparent}
.foot{padding:44px 0 60px}.footgrid{display:flex;justify-content:space-between;gap:30px;flex-wrap:wrap}
.foot nav{display:flex;gap:22px;flex-wrap:wrap}.foot nav a{color:var(--dim)}.foot p{max-width:360px;margin-top:12px;font-size:14.5px}
.prewrap{position:relative}.prewrap pre{padding-right:74px}.prewrap .copy{position:absolute;top:8px;right:8px;background:var(--panel);color:var(--dim);border:1px solid var(--line);border-radius:6px;padding:3px 9px;font:600 11px/1.5 var(--mono);cursor:pointer}
.prewrap .copy:hover,.prewrap .copy:focus-visible{color:var(--text);border-color:var(--dim)}
@media (max-width:820px){.grid3,.grid2{grid-template-columns:1fr}section{padding:56px 0}.hero{padding:60px 0 52px}
.burger{display:block}.nav{display:none;position:absolute;left:0;right:0;top:60px;background:var(--bg);border-bottom:1px solid var(--line);flex-direction:column;align-items:flex-start;padding:16px 24px;gap:16px}.nav.open{display:flex}}
@media (prefers-reduced-motion:reduce){html{scroll-behavior:auto}}'''

LAYOUT_JS = '''(function(){
  var b=document.querySelector('.burger'),n=document.querySelector('.nav');
  if(b&&n){b.addEventListener('click',function(){var o=n.classList.toggle('open');b.setAttribute('aria-expanded',o?'true':'false');});}
  var p=location.pathname.replace(/\\/$/,'')||'/';
  document.querySelectorAll('.nav a').forEach(function(a){var h=a.getAttribute('href');if(h===p||(h!=='/'&&p.indexOf(h+'/')===0)){a.classList.add('on');a.setAttribute('aria-current','page');}});
  if(navigator.clipboard){document.querySelectorAll('pre').forEach(function(pre){
    var w=document.createElement('div');w.className='prewrap';if(pre.style.maxWidth){w.style.maxWidth=pre.style.maxWidth;}if(pre.style.marginTop){w.style.marginTop=pre.style.marginTop;pre.style.marginTop='0';}
    pre.parentNode.insertBefore(w,pre);w.appendChild(pre);
    var c=document.createElement('button');c.type='button';c.className='copy';c.textContent='Copy';c.setAttribute('aria-label','Copy to clipboard');
    c.addEventListener('click',function(){navigator.clipboard.writeText(pre.textContent.replace(/\\n$/,'')).then(function(){c.textContent='Copied';setTimeout(function(){c.textContent='Copy';},1500);});});
    w.appendChild(c);});}
})();'''

HOME = '''<section class="hero"><div class="wrap">
  <p class="kicker">Cloud-agnostic pipeline engine &middot; alpha</p>
  <h1>The pipeline engine your AI agent can operate.<br>On any cloud, or your laptop.</h1>
  <p class="lead">Runnel runs data and GPU pipelines as plain containers on any Kubernetes: any cloud, your own servers, or your laptop. An agent builds, runs and debugs them through 45 built-in tools. Your data never leaves your cloud account.</p>
  <div class="row"><a class="btn" href="https://github.com/runnel-stream/runnel">Get it on GitHub</a><a class="btn ghost" href="/agents">See what an agent can do</a></div>
  <pre style="max-width:720px;margin-top:28px;font-size:15px;padding:22px 24px"><code><span class="c"># all you need is Docker</span>
brew install runnel-stream/tap/runnel
runnel up</code></pre>
  <p class="note" style="margin-top:10px;max-width:none">It starts a first Run and opens the console on it. Then <code style="white-space:nowrap">runnel demo</code> deletes a pod in the middle of a Run and checks that no row was lost. <a href="/docs/first-pipeline">Your first pipeline</a> goes through it step by step. No cluster yet? The CLI creates a small one on your machine. <code style="white-space:nowrap">runnel install</code> uses a cluster of your own.</p>
</div></section>

<section><div class="wrap">
  <p class="kicker">Quick start</p>
  <h2>Three commands, then ask your agent for a pipeline</h2>
  <p class="lead">Install the CLI, start Runnel in Docker, and give your coding agent its tools. From there you say what you want in plain words.</p>
  @@QUICK@@
  <div class="row" style="margin-top:22px"><a class="btn ghost" href="/docs/first-pipeline">Your first pipeline</a><a class="btn ghost" href="/docs/connect-agent">Connect your agent</a></div>
</div></section>

<section><div class="wrap">
  <p class="kicker">Why it exists</p>
  <h2>Three things other engines do not combine</h2>
  <div class="grid3">
    <div class="card"><h3>Agent-first</h3><p class="dim">A built-in MCP server. An agent creates projects, writes pipelines, installs nodes, starts runs, reads logs and traces, and queries run history in SQL. No screen needed.</p><p class="fact">45 tools &middot; waits built in &middot; no secrets pass through</p></div>
    <div class="card"><h3>Your cluster, your bucket</h3><p class="dim">The engine is yours to install. Records flow between your pods and your object storage. Nothing about your data is sent to us, because there is nowhere of ours for it to go.</p><p class="fact">Any Kubernetes &middot; GCS and S3 &middot; no vendor control plane</p></div>
    <div class="card"><h3>Any container, on spot machines</h3><p class="dim">A node is any image that reads stdin and writes stdout. No SDK, no DAG code. Nodes recover when a machine is taken away, so cheap spot capacity is usable.</p><p class="fact">GPU training resumed 31 s after its pod was deleted</p></div>
  </div>
</div></section>

<section><div class="wrap">
  <p class="kicker">How a pipeline works</p>
  <h2>A pipeline is a graph of containers. Rows flow along the edges.</h2>
  <p class="lead">You list the nodes and join them with edges. Each node is a container that reads rows on stdin and writes rows on stdout, so what one node writes is what the next one reads, while both are running.</p>
  @@PIPE@@
  <div class="grid3">
    <div class="card"><h3>A node is one step</h3><p class="dim">Use a ready-made rill by name, such as <code>sql</code>, <code>http</code> or <code>kafka</code>, and give it a config. Or use any image of yours. A node names the machine it wants, and the credential it may use.</p></div>
    <div class="card"><h3>An edge is a stream</h3><p class="dim">Rows go to the next node as they are written, one JSON object per line. Nobody waits for a finished file, and a slow reader loses nothing. A stream can be larger than any machine's memory.</p></div>
    <div class="card"><h3>Branch, spread, repeat</h3><p class="dim">A router sends rows down different edges. A parallel node runs as many pods that share the input. A Schedule starts Runs on a cron, a Queue starts one per work item.</p></div>
  </div>
  <div class="row" style="margin-top:22px"><a class="btn ghost" href="/docs/how-it-works">The pipeline, in full</a><a class="btn ghost" href="/recipes">Recipes to start from</a></div>
</div></section>

<section><div class="wrap">
  <p class="kicker">Underneath</p>
  <h2>Runnel carries the rows. Your bucket remembers them.</h2>
  <p class="lead">Runnel starts one pod per node, carries the rows from one to the next, and keeps them in your object storage on the way.</p>
  @@PARTS@@
  <div class="grid3">
    <div class="card"><h3>1. Write it</h3><p class="dim">You, or your agent, write a Pipeline: nodes and the edges between them. The operator answers whether it is valid, and why not when it is not.</p></div>
    <div class="card"><h3>2. Run it</h3><p class="dim">A Run makes a pod for every node. A small shim in each pod feeds your program its input and takes its output. Your program needs no SDK.</p></div>
    <div class="card"><h3>3. Lose a machine</h3><p class="dim">Rows already written are in the bucket. A node whose pod is gone starts again alone; the nodes before it do not run again.</p></div>
  </div>
  <div class="row" style="margin-top:22px"><a class="btn ghost" href="/docs/how-it-works#the-parts">The parts, in full</a></div>
</div></section>

<section><div class="wrap">
  <p class="kicker">How it looks</p>
  <h2>A pipeline is a short YAML file. Or one sentence to an agent.</h2>
  <div class="grid2">
    <pre><code><span class="k">kind</span>: Pipeline
<span class="k">metadata</span>: {name: train}
<span class="k">spec</span>:
  <span class="k">nodes</span>:
    - <span class="k">id</span>: start
      <span class="k">rill</span>: inline@0.1.1
      <span class="k">config</span>: {value: go}
    - <span class="k">id</span>: train
      <span class="k">rill</span>: pytorch@0.1.0
      <span class="k">nodeClass</span>: gpu-t4-spot
      <span class="k">config</span>:
        <span class="k">packages</span>: [tqdm]
        <span class="k">checkpoint</span>:
          <span class="k">url</span>: <span class="s">"gs://my-bucket/ckpt/&#123;&#123;$.job&#125;&#125;/"</span>
        <span class="k">code</span>: |
          <span class="c"># your training loop</span>
  <span class="k">edges</span>:
    - {from: start, to: train}</code></pre>
    <div class="chat">
      <div class="msg"><b>You</b>Train the small model on a spot GPU and keep checkpoints in our bucket.</div>
      <div class="msg tool">list_rills &rarr; pytorch@0.1.0<br>list_node_classes &rarr; gpu-t4-spot<br>apply_pipeline &rarr; valid<br>start_run &rarr; train-1798063086<br>wait_for_run &rarr; running<br>run_logs &rarr; "cuda True Tesla T4"</div>
      <div class="msg"><b>Agent</b>Running on a T4. First checkpoint is in the bucket. The node was replaced once and picked up from step 231.</div>
    </div>
  </div>
</div></section>

<section><div class="wrap">
  <p class="kicker">Rills</p>
  <h2><span data-rill-count>Ready-made</span> nodes, installed once, used by name</h2>
  <p class="lead">A rill is a container with a typed config form. Sources, transforms and sinks for files, buckets, SQL, HTTP, Python, JavaScript and PyTorch.</p>
  <div class="grid3" data-rills data-limit="6"></div>
  <div class="row"><a class="btn ghost" href="/rills">All rills</a><a class="btn ghost" href="/recipes">Recipes: whole pipelines to start from</a></div>
</div></section>

<section><div class="wrap">
  <p class="kicker">Honest comparison</p>
  <h2>Where Runnel is ahead, and where it is not</h2>
  <div class="tablewrap"><table>
    <thead><tr><th></th><th>Runnel</th><th>Airflow</th><th>Dagster</th><th>Argo Workflows</th><th>Modal</th></tr></thead>
    <tbody>
      <tr><td>Agent can operate it end to end, built in</td><td class="y us">Yes, 45 tools</td><td class="n">Add-ons</td><td class="n">Add-ons</td><td class="n">No</td><td class="n">Partly</td></tr>
      <tr><td>Data stays in your own cloud account</td><td class="y us">Yes</td><td class="y">Self-hosted</td><td class="y">Self-hosted</td><td class="y">Yes</td><td class="n">No, hosted</td></tr>
      <tr><td>Any language, no SDK in your code</td><td class="y us">Yes</td><td class="n">Python</td><td class="n">Python</td><td class="y">Yes</td><td class="n">Python</td></tr>
      <tr><td>Streams records between steps</td><td class="y us">Yes</td><td class="n">No</td><td class="n">No</td><td class="n">Files</td><td class="n">No</td></tr>
      <tr><td>Survives losing a spot machine mid-step</td><td class="y us">Yes, tested</td><td class="n">Retry step</td><td class="n">Retry step</td><td class="n">Retry step</td><td class="y">Yes</td></tr>
      <tr><td>Short-lived cloud credentials per node</td><td class="y us">Yes</td><td class="n">Your setup</td><td class="n">Your setup</td><td class="n">Your setup</td><td class="y">Managed</td></tr>
      <tr><td>Ready-made integrations</td><td class="n us">44</td><td class="y">Hundreds</td><td class="y">Many</td><td class="n">Few</td><td class="n">Few</td></tr>
      <tr><td>Years in production, large community</td><td class="n us">No</td><td class="y">Yes</td><td class="y">Yes</td><td class="y">Yes</td><td class="y">Yes</td></tr>
      <tr><td>Cloud-agnostic</td><td class="y us">Yes</td><td class="y">Yes</td><td class="y">Yes</td><td class="y">Yes</td><td class="n">No, hosted</td></tr>
      <tr><td>Try it on a laptop with only Docker</td><td class="y us">Yes, one command</td><td class="y">Yes</td><td class="y">Yes</td><td class="n">Needs a cluster</td><td class="n">Hosted</td></tr>
    </tbody>
  </table></div>
  <p class="note" style="margin-top:22px">Other tools change quickly; check their current docs before deciding. If you need hundreds of connectors or asset lineage today, pick one of them.</p>
  <div class="row"><a class="btn ghost" href="/compare/airflow">vs Airflow</a><a class="btn ghost" href="/compare/dagster">vs Dagster</a><a class="btn ghost" href="/compare/argo-workflows">vs Argo Workflows</a><a class="btn ghost" href="/compare/prefect">vs Prefect</a><a class="btn ghost" href="/compare/modal">vs Modal</a></div>
</div></section>

<section class="tight"><div class="wrap">
  <p class="kicker">Status</p>
  <h2>Early, and said plainly</h2>
  <div class="grid2">
    <ul class="plain"><li>In production on Google Cloud; built for any Kubernetes.</li><li>One command sets it up on a laptop with Docker.</li><li>Tested recovery from pod and node loss.</li><li>GPU training with checkpoints proven on a spot T4.</li><li>Run history, logs, traces and cost per project.</li><li>Open source under Apache 2.0, <a href="https://github.com/runnel-stream/runnel">on GitHub</a>.</li></ul>
    <ul class="plain no"><li>Alpha. Built by one person.</li><li>No hosted version where we run it for you.</li></ul>
  </div>
</div></section>

<section id="access"><div class="wrap">
  <p class="kicker">Contact</p>
  <h2>Tell us what you would run</h2>
  <p class="lead" style="margin-bottom:26px">Runnel is open source and free to run. If you have real pipelines and a cluster of your own, we would like to hear from you.</p>
  <form class="access" method="post" action="{{ form.early_access.action }}">
    <div><label for="f-email">Work email *</label><input id="f-email" name="email" type="email" maxlength="200" required autocomplete="email"></div>
    <div><label for="f-name">Name *</label><input id="f-name" name="name" type="text" maxlength="200" required autocomplete="name"></div>
    <div><label for="f-usecase">What would you run on Runnel?</label><textarea id="f-usecase" name="usecase" maxlength="2000"></textarea></div>
    <div><button class="btn" type="submit">Send</button></div>
  </form>
</div></section>'''

RILLS_JS = '''(function(){
  var raw={{ setting.rills }};
  function flat(x){if(Array.isArray(x)){var o={};x.forEach(function(f){o[f.name]=f.value;});return o;}return x||{};}
  var rills=(Array.isArray(raw)?raw:[]).map(flat);
  var order={source:0,transform:1,sink:2};
  function el(t,c,txt){var e=document.createElement(t);if(c)e.className=c;if(txt!=null)e.textContent=txt;return e;}
  function card(r){
    var c=el('div','card');var top=el('div');top.style.cssText='display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:8px';
    top.appendChild(el('h3',null,r.title||r.name));top.appendChild(el('span','pill',r.category||''));c.appendChild(top);
    c.appendChild(el('p','dim',r.description||''));
    var f=el('p','fact',r.name+'@'+r.version+(r.cloud?'  \\u00b7  '+r.cloud.split(',').join(' + '):''));c.appendChild(f);return c;
  }
  document.querySelectorAll('[data-rill-count]').forEach(function(n){if(rills.length)n.textContent=rills.length+' ready-made';});
  document.querySelectorAll('[data-rills]').forEach(function(box){
    var cat=box.getAttribute('data-category'),lim=parseInt(box.getAttribute('data-limit')||'0',10),pick=box.getAttribute('data-pick');
    var list=rills.slice();
    if(cat)list=list.filter(function(r){return r.category===cat;});
    if(pick){var names=pick.split(',');list=names.map(function(n){return rills.filter(function(r){return r.name===n;})[0];}).filter(Boolean);}
    else list.sort(function(a,b){return (order[a.category]-order[b.category])||a.name.localeCompare(b.name);});
    if(lim&&!pick)list=list.slice(0,lim);
    list.forEach(function(r){box.appendChild(card(r));});
    if(!list.length)box.appendChild(el('p','dim','The catalogue could not be loaded.'));
  });
})();'''

AGENTS = '''<section class="hero"><div class="wrap">
  <p class="kicker">Agent-first</p>
  <h1>Built to be driven by an agent, not adapted for one</h1>
  <p class="lead">Every Runnel installation serves an MCP endpoint. Connect Claude or any MCP client and it can do what an operator does, with the same limits a person has.</p>
</div></section>
<section><div class="wrap">
  <h2>What an agent can do</h2>
  <div class="grid3">
    <div class="card"><h3>Build</h3><p class="dim">Create projects and environments, write pipelines, queues and schedules, pick machine classes.</p><p class="fact">create_project &middot; apply_pipeline &middot; apply_queue &middot; apply_schedule &middot; list_node_classes</p></div>
    <div class="card"><h3>Find and install nodes</h3><p class="dim">Scan a registry, read a rill's docs and config schema, install a version pinned to its digest.</p><p class="fact">scan_registry &middot; get_rill &middot; install_rill &middot; list_rills</p></div>
    <div class="card"><h3>Run</h3><p class="dim">Start and stop runs, push work items, wait without polling loops of its own.</p><p class="fact">start_run &middot; stop_run &middot; push_items &middot; wait_for_run</p></div>
    <div class="card"><h3>Debug</h3><p class="dim">Read a node's log, its memory and CPU, its trace, and the records it wrote.</p><p class="fact">run_logs &middot; run_samples &middot; run_spans &middot; read_stream</p></div>
    <div class="card"><h3>Ask history</h3><p class="dim">Every run is kept after its pods are gone. Read-only SQL answers questions across all of them.</p><p class="fact">query_history &middot; list_runs &middot; run_stats</p></div>
    <div class="card"><h3>Get alerted</h3><p class="dim">Webhooks tell a person or another agent when a run fails.</p><p class="fact">apply_notifier &middot; list_notifiers</p></div>
  </div>
</div></section>
<section><div class="wrap">
  <h2>What an agent cannot do, on purpose</h2>
  <div class="grid2">
    <ul class="plain no"><li>Create or read secrets. A person sets those in the console.</li><li>Set cloud credentials or registry passwords.</li><li>Reach outside its projects.</li><li>Give a pipeline a service account of its choosing.</li></ul>
    <div><p class="dim">A pipeline names a credential; it never holds a key. The engine mints short-lived cloud credentials for each node at run time, narrowed to what that node declared it needs.</p><p class="dim">Rill docs and config schemas are written to be read by a model: one page each, exact field names, no marketing.</p></div>
  </div>
</div></section>
<section><div class="wrap">
  <h2>A real session</h2>
  <p class="lead" style="margin-bottom:26px">The calls behind our first GPU training run, in order.</p>
  <pre><code>install_rill   {registry: starter, repository: pytorch, tag: 0.1.0}
apply_pipeline {project: demo, environment: dev, pipeline: {...}}   <span class="c">&rarr; valid: true</span>
start_run      {pipeline: pytorch-smoke, params: {job: smoke-1}}    <span class="c">&rarr; pytorch-smoke-1798063086</span>
wait_for_run   {run: pytorch-smoke-1798063086}                      <span class="c">&rarr; running</span>
run_logs       {node: train}                                        <span class="c">&rarr; "cuda True Tesla T4"</span>
<span class="c"># the node's pod is deleted on purpose</span>
run_logs       {node: train}                                        <span class="c">&rarr; "starting at step 231 on cuda"</span>
wait_for_run   {run: pytorch-smoke-1798063086}                      <span class="c">&rarr; succeeded</span></code></pre>
  <div class="row"><a class="btn" href="https://github.com/runnel-stream/runnel">Get it on GitHub</a></div>
</div></section>'''

SECURITY = '''<section class="hero"><div class="wrap">
  <p class="kicker">Your data</p>
  <h1>It runs where your data already is</h1>
  <p class="lead">Runnel is software you install in your own Kubernetes cluster. There is no Runnel cloud that your records pass through.</p>
</div></section>
<section><div class="wrap">
  <h2>Where things live</h2>
  <div class="tablewrap"><table>
    <thead><tr><th>What</th><th>Where it is</th><th>Who can read it</th></tr></thead>
    <tbody>
      <tr><td>Records flowing between nodes</td><td>Your pods and your bucket</td><td>Your cluster</td></tr>
      <tr><td>Checkpoints and outputs</td><td>Your bucket (GCS or S3)</td><td>Whoever you grant</td></tr>
      <tr><td>Run history, logs, traces</td><td>Your bucket</td><td>Your console and your agents</td></tr>
      <tr><td>Secrets and cloud credentials</td><td>Your cluster's Secrets</td><td>The engine, per node, short-lived</td></tr>
      <tr><td>Container images</td><td>Your registry, or public ones you choose</td><td>Your cluster</td></tr>
    </tbody>
  </table></div>
</div></section>
<section><div class="wrap">
  <h2>How access is kept narrow</h2>
  <div class="grid3">
    <div class="card"><h3>No keys in pipelines</h3><p class="dim">A node declares what it needs. A broker mints a short-lived credential for that node only. Nothing long-lived is mounted.</p></div>
    <div class="card"><h3>Projects are walls</h3><p class="dim">Each environment is a namespace with its own network policy and admission rules. A credential works only in the projects it was granted to.</p></div>
    <div class="card"><h3>A node can refuse</h3><p class="dim">A node can opt out of a project's default credential and run with none. Then nothing is minted for it at all.</p></div>
  </div>
</div></section>
<section><div class="wrap">
  <h2>What we do not claim</h2>
  <ul class="plain no" style="max-width:720px"><li>No security audit by a third party yet.</li><li>No compliance certificates.</li><li>If you use the optional hosted console, it connects to your cluster's own console. Ask us exactly what it can see before you turn it on.</li></ul>
  <div class="row"><a class="btn" href="/#access">Talk to us</a></div>
</div></section>'''

RILLS = '''<section class="hero"><div class="wrap">
  <p class="kicker">Rills</p>
  <h1><span data-rill-count>Ready-made</span> nodes</h1>
  <p class="lead">Install a rill once and every pipeline can name it. Each one is a small container with a typed config, built for both processor architectures where it can be.</p>
</div></section>
<section><div class="wrap"><h2>Sources</h2><p class="dim">Start a stream.</p><div class="grid3" data-rills data-category="source"></div></div></section>
<section><div class="wrap"><h2>Transforms</h2><p class="dim">Read records, write records.</p><div class="grid3" data-rills data-category="transform"></div></div></section>
<section><div class="wrap"><h2>Sinks</h2><p class="dim">End a stream.</p><div class="grid3" data-rills data-category="sink"></div></div></section>
<section class="tight"><div class="wrap">
  <h2>Need one that is not here?</h2>
  <p class="lead">Any container that reads stdin and writes stdout is a node already. Add a small descriptor and it becomes a rill with a config form.</p>
  <div class="row"><a class="btn" href="https://github.com/runnel-stream/runnel/blob/main/docs/guide/rills.md">How to write a rill</a></div>
</div></section>'''

import html as _html, os, re, glob, yaml, graph

REPO = "https://github.com/runnel-stream/runnel/tree/main/recipes/"

def esc(t):
    return _html.escape(t, quote=False).replace("{", "&#123;").replace("}", "&#125;")

def slug(t):
    return re.sub(r"[^a-z0-9]+", "-", t.lower()).strip("-")

def inline(t):
    out = []
    for i, part in enumerate(re.split(r"`([^`]+)`", t)):
        if i % 2:
            out.append("<code>" + esc(part) + "</code>")
        else:
            part = esc(part)
            part = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", part)
            # The link's address goes into an attribute: no quote or angle
            # bracket may be in it. The text is escaped already, an & included.
            part = re.sub(r"\[([^\]]+)\]\((#[a-z0-9-]+|https://[^)\s\"'<>]+)\)",
                          r'<a href="\2">\1</a>', part)
            out.append(part)
    return "".join(out)

def cells(line):
    """A table row's cells; a | inside `code` does not split."""
    out, cur, code = [], "", False
    for ch in line.strip()[1:]:
        if ch == "`": code = not code
        if ch == "|" and not code:
            out.append(cur.strip()); cur = ""
        else:
            cur += ch
    if cur.strip(): out.append(cur.strip())
    return out

def md(text):
    """The subset of markdown the recipes' READMEs and the rills' docs use."""
    lines, out, i = text.split("\n"), [], 0
    block = re.compile(r"(```|#{1,4} |\||- |\d+\. )")
    def items(pat):
        nonlocal i
        got = []
        while i < len(lines) and (re.match(pat, lines[i]) or (lines[i].startswith("  ") and lines[i].strip() and got)):
            m = re.match(pat, lines[i])
            if m: got.append(lines[i][m.end():])
            else: got[-1] += " " + lines[i].strip()
            i += 1
        return "".join("<li>" + inline(x) + "</li>" for x in got)
    while i < len(lines):
        l = lines[i]
        if l.startswith("```"):
            j = i + 1
            while not lines[j].startswith("```"): j += 1
            out.append("<pre><code>" + esc("\n".join(lines[i+1:j])) + "</code></pre>"); i = j + 1
        elif re.match(r"#{2,4} ", l):
            n = len(l.split(" ")[0]); t = l[n+1:]
            out.append('<h%d id="%s">%s</h%d>' % (n, slug(t), inline(t), n)); i += 1
        elif l.startswith("# "):
            i += 1  # the page has its own h1
        elif l.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                rows.append(cells(lines[i])); i += 1
            head, body = rows[0], rows[2:]
            width = max(len(r) for r in rows)
            pad = lambda r: r + [""] * (width - len(r))
            out.append('<div class="tablewrap"><table><thead><tr>' + "".join("<th>" + inline(c) + "</th>" for c in pad(head)) + "</tr></thead><tbody>" +
                       "".join("<tr>" + "".join("<td>" + inline(c) + "</td>" for c in pad(r)) + "</tr>" for r in body) + "</tbody></table></div>")
        elif l.startswith("- "):
            out.append("<ul>" + items(r"- ") + "</ul>")
        elif re.match(r"\d+\. ", l):
            out.append("<ol>" + items(r"\d+\. ") + "</ol>")
        elif not l.strip():
            i += 1
        else:
            para = []
            while i < len(lines) and lines[i].strip() and not block.match(lines[i]):
                para.append(lines[i].strip()); i += 1
            out.append("<p>" + inline(" ".join(para)) + "</p>")
    return "\n".join(out)

def recipes():
    out = []
    for d in sorted(glob.glob("../recipes/*/")):
        name = os.path.basename(d.rstrip("/"))
        readme = open(d + "README.md").read()
        title, summary, body = readme.split("\n", 2)
        files = [f for f in ("pipeline.yaml", "queue.yaml", "schedule.yaml", "notifier.yaml") if os.path.exists(d + f)]
        rills = sorted(set(re.findall(r"rill: ([a-z0-9-]+)@", open(d + "pipeline.yaml").read())))
        tested = body.split("## Tested", 1)[1]
        state = "schemas checked" if "Not run end to end yet" in tested else "run in part" if "Run in part" in tested else "run end to end"
        out.append({"name": name, "title": title[2:], "summary": summary, "body": body, "rills": rills, "state": state,
                    "open": "credentials:" not in open(d + "pipeline.yaml").read(),
                    "flow": [x for x in re.findall(r"rill: ([a-z0-9-]+)@", open(d + "pipeline.yaml").read()) if x not in ("inline", "devnull")],
                    "graph": graph.svg(yaml.safe_load(open(d + "pipeline.yaml")), "The nodes of the pipeline " + name),
                    "files": [(f, open(d + f).read()) for f in files]})
    out.sort(key=lambda r: (r["name"] != "first-pipeline", r["name"]))
    return out

RECIPES = recipes()

def run_it(r):
    n, flags = r["name"], " --local --project demo --env dev"
    pre = lambda t: '<pre style="max-width:820px"><code>' + t + '</code></pre>'
    p = lambda t, top=True: '<p class="dim" style="max-width:820px' + (';margin-top:14px' if top else '') + '">' + t + '</p>'
    first = p('From a terminal. The first command needs only Docker; skip it when you have a cluster with Runnel, and leave out <code>--local</code>.', False)
    if r["open"]:
        assert n == "first-pipeline", "the examples below name its nodes"
        return (first + pre('runnel up --no-console\nrunnel recipe apply ' + n + flags + ' --create --install-rills --run') +
                p('It needs no credential: the command installs the rills, writes the pipeline, starts a Run and waits for its end. <a href="/docs/first-pipeline">Your first pipeline</a> goes through it step by step. To change a value:') +
                pre('runnel recipe apply ' + n + flags + ' --run --set orders.generate.count=1000000') +
                p('Or tell your agent, connected with <code>runnel mcp --local</code>:') +
                pre('Set up the Runnel recipe ' + n + ' in project demo, environment dev. Run it and show me five rows that passed the node mark.'))
    return (first + pre('runnel up --no-console\nrunnel recipe apply ' + n + flags + ' --create --install-rills') +
            p('It installs the rills, writes the objects and names the credentials you still have to make. A schedule is applied suspended. The hosts and names are examples; give yours with <code>--set NODE.FIELD=VALUE</code>, or save the files and change them:') +
            pre('runnel recipe save ' + n + '\n<span class="c"># change the files, then</span>\nrunnel recipe apply ./' + n + flags) +
            p('With the credentials made, <code>--run</code> starts a Run and waits for its end. <a href="/docs/recipes">The recipe command</a> has the rest.') +
            pre('runnel recipe apply ./' + n + flags + ' --run') +
            p('Or tell your agent, connected with <code>runnel mcp --local</code>:') +
            pre('Read the recipe ' + n + ' with get_recipe and set it up in project demo, environment dev. Ask me for the hosts and credential names.'))

def recipe_page(r):
    pills = "".join('<span class="pill">' + esc(x) + "</span>" for x in r["rills"])
    files = "".join("<h3>" + f + "</h3><pre><code>" + esc(t.rstrip("\n")) + "</code></pre>" for f, t in r["files"])
    return ('<section class="hero"><div class="wrap"><p class="kicker"><a href="/recipes">Recipes</a></p><h1>' + esc(r["title"]) + '</h1>'
            '<p class="lead">' + inline(r["summary"]) + '</p><div class="pills">' + pills + '<span class="pill"><a href="#tested" style="color:inherit">' + r["state"] + '</a></span></div>'
            '<div class="row"><a class="btn" href="' + REPO + r["name"] + '">Get it on GitHub</a><a class="btn ghost" href="/recipes">All recipes</a></div></div></section>'
            '<section class="tight"><div class="wrap"><h2>The pipeline</h2><div class="graphwrap">' + r["graph"] + '</div></div></section>'
            '<section class="tight"><div class="wrap"><h2>Run it</h2>' + run_it(r) + '</div></section>'
            '<section><div class="wrap"><div class="md">' + md(r["body"]) + '</div></div></section>'
            '<section><div class="wrap"><h2>The objects</h2><p class="dim">Copy them, change the hosts, buckets and names to yours, and apply them. The names here are examples.</p>'
            '<div class="md" style="max-width:none">' + files + '</div></div></section>')

RECIPES_INDEX = ('<section class="hero"><div class="wrap"><p class="kicker">Recipes</p><h1>Pipelines you can start from</h1>'
    '<p class="lead">Whole pipelines for common jobs, each with the credentials it needs, what to change and where its limits are. Copy one, change the names, apply it.</p></div></section>'
    '<section><div class="wrap"><div class="grid3" style="margin-top:0">' +
    "".join('<a class="card" href="/recipes/' + r["name"] + '"><div style="display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:8px"><h3 style="margin:0">' + esc(r["title"]) + '</h3><span class="pill" style="white-space:nowrap">' + r["state"] + '</span></div><p class="dim">' + inline(r["summary"]) + '</p><p class="fact">' + " &rarr; ".join(r["flow"]) + '</p></a>' for r in RECIPES) +
    '</div></div></section>'
    '<section class="tight"><div class="wrap"><h2>They are in the source</h2><p class="lead">Each recipe is a folder of the repository. A test checks every one against the config schemas of the rills it names.</p>'
    '<div class="row"><a class="btn" href="' + REPO.rstrip("/") + '">Recipes on GitHub</a><a class="btn ghost" href="/rills">All rills</a></div></div></section>')

COMPARE_ORDER = ["airflow", "dagster", "argo-workflows", "prefect", "modal"]

def compares():
    out = []
    for name in COMPARE_ORDER:
        lines = open("compare/" + name + ".md").read().split("\n")
        out.append({"name": name, "title": lines[0][2:], "summary": lines[1], "other": lines[0][2:].split(" vs ", 1)[1], "body": "\n".join(lines[2:])})
    return out

COMPARES = compares()

def compare_page(c):
    others = "".join('<a class="btn ghost" href="/compare/' + o["name"] + '">vs ' + esc(o["other"]) + '</a>' for o in COMPARES if o is not c)
    return ('<section class="hero"><div class="wrap"><p class="kicker"><a href="/compare">Compare</a></p><h1>' + esc(c["title"]) + '</h1>'
            '<p class="lead">' + inline(c["summary"]) + '</p></div></section>'
            '<section class="tight"><div class="wrap"><div class="md" style="max-width:860px">' + md(c["body"]) + '</div></div></section>'
            '<section class="tight"><div class="wrap"><h2>Other comparisons</h2><div class="row">' + others + '</div></div></section>')

COMPARE_INDEX = ('<section class="hero"><div class="wrap"><p class="kicker">Compare</p><h1>Runnel next to the tools you know</h1>'
    '<p class="lead">Runnel is young and small. Each page says where it is built differently, and where the other tool is the better choice.</p></div></section>'
    '<section><div class="wrap"><div class="grid3" style="margin-top:0">' +
    "".join('<a class="card" href="/compare/' + c["name"] + '"><h3>' + esc(c["title"]) + '</h3><p>' + inline(c["summary"]) + '</p></a>' for c in COMPARES) +
    '</div></div></section>')

def parts_svg():
    """The parts of an installation and what goes between them, drawn as the pipeline graphs are."""
    W, H = 196, 58
    boxes = {  # name: (x, y, title, what)
        "you": (20, 176, "you or an agent", "CLI, MCP, browser"),
        "console": (268, 176, "console", "API, screens, tools"),
        "operator": (516, 40, "operator", "a pod for every node"),
        "coordinator": (516, 176, "coordinator", "carries the rows"),
        "broker": (516, 312, "credential broker", "short-lived logins"),
        "pods": (764, 108, "node pods", "shim + your container"),
        "bucket": (764, 244, "your bucket", "rows, logs, history"),
    }
    edges = [("you", "console"), ("console", "operator"), ("console", "coordinator"), ("operator", "pods"),
             ("coordinator", "pods"), ("broker", "pods"), ("coordinator", "bucket")]
    out = ['<svg class="graph" viewBox="0 0 980 410" width="980" height="410" role="img" aria-label="'
           'You or an agent talk to the console. The operator makes a pod for every node, the coordinator carries the rows '
           'between the pods and keeps them in your bucket, and the credential broker gives the pods short-lived logins.">']
    for a, b in edges:
        x1, y1 = boxes[a][0] + W, boxes[a][1] + H / 2
        x2, y2 = boxes[b][0], boxes[b][1] + H / 2
        mx = (x1 + x2) / 2
        out.append('<path class="edge" d="M%d %d C%d %d %d %d %d %d"/>' % (x1, y1, mx, y1, mx, y2, x2, y2))
        out.append('<circle class="dot" cx="%d" cy="%d" r="3"/><circle class="dot" cx="%d" cy="%d" r="3"/>' % (x1, y1, x2, y2))
    for x, y, title, what in boxes.values():
        out.append('<g><rect class="node" x="%d" y="%d" width="%d" height="%d" rx="10"/>' % (x, y, W, H)
                   + '<text class="id" x="%d" y="%d">%s</text><text class="rill" x="%d" y="%d">%s</text></g>'
                   % (x + 14, y + 24, esc(title), x + 14, y + 43, esc(what)))
    out.append("</svg>")
    return "".join(out)

PARTS = '<div class="graphwrap">' + parts_svg() + '</div>'

def pipe_fig():
    """The first recipe, as the chart of its nodes and as the text that makes it."""
    src = open("../recipes/first-pipeline/pipeline.yaml").read()
    text = "\n".join(l for l in src.split("\n") if not l.lstrip().startswith("#")).strip()
    return ('<div class="graphwrap">' + graph.svg(yaml.safe_load(src), "The four nodes of the pipeline first-pipeline, joined left to right") + '</div>'
            '<pre style="margin-top:18px;max-width:820px"><code>' + esc(text) + '</code></pre>')

PIPE = pipe_fig()

GUIDE = "https://github.com/runnel-stream/runnel/blob/main/docs/guide/"
DOC_ORDER = ["first-pipeline", "how-it-works", "connect-agent", "recipes", "from-airflow"]
MORE_GUIDES = [("local", "Runnel on your machine", "What runnel up makes, where the data is, what was tested."),
    ("agents", "Coding agents", "Every tool, the waits and the rules."), ("rills", "Rills", "Ready-made nodes, and how to write one."),
    ("credentials", "Credentials", "Short-lived cloud credentials and static secrets for nodes."), ("queues", "Queues", "One Run per work item."),
    ("schedules", "Schedules", "Runs on a cron."), ("alerts", "Alerts", "A webhook when a Run fails."), ("history", "Run history", "Every Run kept, and SQL over it."),
    ("cost", "Cost", "What the machines cost, by project and pipeline."), ("parallel-nodes", "Parallel nodes", "Many pods for one node."),
    ("large-data", "Large data", "Streams that do not fit in memory."), ("console", "The console", "The screens."), ("operations", "Operations", "Installing and running Runnel on a cluster.")]

def docs():
    out = []
    for name in DOC_ORDER:
        text = open("../docs/guide/" + name + ".md").read()
        for other in DOC_ORDER:  # these are pages of the site
            text = text.replace(GUIDE + other + ".md", "https://runnel.stream/docs/" + other)
        title, _, rest = text.split("\n", 2)
        summary, body = rest.split("\n", 1)
        assert title.startswith("# ") and summary.strip() and not body.split("\n", 1)[0].strip(), name
        out.append({"name": name, "title": title[2:], "summary": summary, "body": body})
    return out

DOCS = docs()

def doc_body(d):
    """The page's text; on how-it-works the chart of the parts goes under their heading."""
    html = md(d["body"])
    if d["name"] == "how-it-works":
        mark = '<h2 id="the-parts">The parts</h2>'
        assert mark in html
        html = html.replace(mark, mark + PARTS)
    return html

def doc_page(d):
    others = "".join('<a class="btn ghost" href="/docs/' + o["name"] + '">' + esc(o["title"]) + '</a>' for o in DOCS if o is not d)
    return ('<section class="hero"><div class="wrap"><p class="kicker"><a href="/docs">Docs</a></p><h1>' + esc(d["title"]) + '</h1>'
            '<p class="lead">' + inline(d["summary"]) + '</p></div></section>'
            + ('<section class="tight"><div class="wrap">' + PIPE.split("<pre")[0] + '</div></section>' if d["name"] == "how-it-works" else '') +
            '<section class="tight"><div class="wrap"><div class="md">' + doc_body(d) + '</div></div></section>'
            '<section class="tight"><div class="wrap"><h2>More</h2><div class="row">' + others + '<a class="btn ghost" href="/docs">All docs</a></div></div></section>')

DOCS_INDEX = ('<section class="hero"><div class="wrap"><p class="kicker">Docs</p><h1>Start here</h1>'
    '<p class="lead">Four short pages take you from an empty machine to a finished Run and an agent that writes the next pipeline. A fifth is for a team that comes from Airflow. The reference guides are in the repository.</p></div></section>'
    '<section><div class="wrap"><div class="grid3" style="margin-top:0">' +
    "".join('<a class="card" href="/docs/' + d["name"] + '"><h3>' + esc(d["title"]) + '</h3><p class="dim">' + inline(d["summary"]) + '</p></a>' for d in DOCS) +
    '</div></div></section>'
    '<section class="tight"><div class="wrap"><h2>The guides</h2><p class="lead">Kept next to the code they describe, on GitHub.</p><div class="grid3">' +
    "".join('<a class="card" href="' + GUIDE + n + '.md"><h3>' + esc(t) + '</h3><p class="dim">' + esc(x) + '</p></a>' for n, t, x in MORE_GUIDES) +
    '</div></div></section>')


def term(title, lines, cls=""):
    """A terminal window whose lines the page's script plays back. Each line is (kind, text):
    cmd and ask are typed, the others appear. All the text is in the HTML as built."""
    out = []
    for kind, text in lines:
        mark = {"cmd": '<span class="tp">$ </span>', "ask": '<span class="tp">&gt; </span>', "tool": '<span class="td">&#9679; </span>', "res": '<span class="tc">  &#9151; </span>'}.get(kind, "")
        out.append('<div class="tl t-%s" data-k="%s">%s<span class="tx">%s</span></div>' % (kind, kind, mark, esc(text)))
    return ('<div class="term %s"><div class="tbar"><i></i><i></i><i></i><b>%s</b></div><div class="tbody">%s</div></div>' % (cls, esc(title), "".join(out)))

# The quick start is built from the recordings in quickstart/ (see its README).
import json as _json

def _cast(name):
    rows = [_json.loads(l) for l in open("quickstart/" + name, encoding="utf-8")][1:]
    return re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", "".join(r[2] for r in rows)).replace("\r", "")

def _shown(name, lines):
    """The lines of a window, each of which must be a whole line of the recording."""
    have = set(l.strip() for l in _cast(name).split("\n"))
    for kind, text in lines:
        if kind not in ("cmd", "gap") and text not in have:
            raise SystemExit("quick start: %s has no line %r" % (name, text))
    return lines

QUICK_LEFT = (
    [("cmd", "brew install runnel-stream/tap/runnel")] +
    _shown("1-brew-install.cast", [
        ("out", "==> Do you want to proceed with the trust change? [y/n]"),
        ("out", "==> Trusted formula runnel-stream/tap/runnel"),
        ("out", "==> Fetching downloads for: runnel"),
        ("out", "==> Installing runnel from runnel-stream/tap"),
        ("out", "\U0001F37A  /opt/homebrew/Cellar/runnel/0.3.7: 6 files, 49.6MB, built in 1 second")]) +
    [("gap", ""), ("cmd", "runnel up --no-console")] +
    _shown("2-runnel-up.cast", [
        ("out", "Docker: ok (4 CPUs, 15.3 GiB)"),
        ("slow", "Creating the local cluster runnel-local ... done (11 s)"),
        ("slow", "Installing Runnel 0.3.7 ... done (51 s)"),
        ("out", "For an agent: runnel mcp --local")]) +
    [("gap", ""), ("cmd", "claude mcp add runnel -- runnel mcp --local")] +
    _shown("3-claude-mcp-add.cast", [
        ("out", "\u2714 Added stdio MCP server runnel with command: runnel mcp --local to local config")]) +
    [("gap", ""), ("cmd", "claude")])

def _result(tool, arg, text, err):
    """One line for a tool's result, computed from what the tool returned."""
    if err: return text
    d = _json.loads(text)
    if tool == "list_rills": return "%d rills installed" % len(d["rills"])
    if tool == "get_recipe": return d["title"] + ": " + ", ".join(d["rills"]) if "name" in arg else "%d recipes" % len(d["recipes"])
    if tool == "get_rill": return d["descriptor"]["description"]
    if tool == "list_projects": return "%d projects" % len(d["projects"])
    if tool == "create_project": return "project %s, environment %s" % (d["name"], d["environments"][0]["name"])
    if tool == "list_registries": return ", ".join("%s: %s, %d rills" % (r["name"], r["url"], len(r["repositories"])) for r in d["registries"])
    if tool == "wait_for_environment": return "%s is %s" % (d["environment"]["name"], d["environment"]["phase"])
    if tool == "apply_pipeline": return "applied: %s, valid: %s" % (str(d["applied"]).lower(), str(d["valid"]).lower())
    if tool == "start_run": return d["name"]
    if tool == "wait_for_run": return "%s, %s" % (d["run"]["phase"], d["run"]["summary"])
    if tool == "run_logs": return d["log"].strip()
    raise SystemExit("quick start: no summary for the tool " + tool)

def _arg(tool, a):
    if tool == "apply_pipeline": return a["pipeline"]["metadata"]["name"]
    return "  ".join(str(v) for k, v in a.items() if k not in ("timeoutSeconds", "records", "tail") and not (k in ("project", "environment") and tool not in ("get_environment", "create_project", "wait_for_environment")))

def _session(name):
    rows = [_json.loads(l) for l in open("quickstart/" + name, encoding="utf-8")]
    cmd = rows[0]["recorder"]["command"]
    out, calls, say = [("ask", cmd[cmd.index("-p") + 1]), ("gap", "")], {}, ""
    for r in rows[1:]:
        ev = r["event"]
        for c in (ev.get("message") or {}).get("content") or []:
            if c.get("type") == "tool_use" and c["name"].startswith("mcp__runnel__"):
                tool = c["name"][len("mcp__runnel__"):]
                calls[c["id"]] = (tool, c["input"])
                out.append(("tool", ("runnel - " + tool + "   " + _arg(tool, c["input"])).rstrip()))
                if tool == "apply_pipeline":
                    spec = c["input"]["pipeline"]["spec"]
                    out.append(("more", "  ->  ".join("%s (%s)" % (n["id"], n.get("rill") or "image " + n["image"]) for n in spec["nodes"])))
                    for n in spec["nodes"]:
                        for route in (n.get("config") or {}).get("routes") or []:
                            out.append(("more", '%s: filter "%s"' % (n["id"], route["filter"])))
            elif c.get("type") == "tool_result" and c["tool_use_id"] in calls:
                tool, arg = calls[c["tool_use_id"]]
                text = c["content"] if isinstance(c["content"], str) else "".join(i.get("text", "") for i in c["content"])
                if tool == "read_stream":
                    recs = _json.loads(text)["records"]
                    out.append(("res", recs[0]))
                    out.extend(("more", x) for x in recs[1:4])
                else:
                    out.append(("res", _result(tool, arg, text, c.get("is_error"))))
            elif c.get("type") == "text" and ev["type"] == "assistant":
                say = c["text"]
    paras = say.split("\n\n")
    note = next(l for l in say.split("\n") if l.startswith("- **CSV node:**"))
    plain = lambda t: t.replace("**", "").replace("`", "")
    out += [("gap", ""), ("say", plain(paras[0])), ("say", plain(note[2:]))]
    return out

QUICK_RIGHT = _session("4-claude-session.jsonl")
QUICK = ('<div class="terms" id="quick">' + term("Terminal", QUICK_LEFT, "t-left") + term("Claude Code", QUICK_RIGHT, "t-right") + '</div>'
         '<p class="note" style="margin-top:14px;max-width:none">Recorded on a Mac with Docker on 30 December 2026, the agent in one take in Claude Code\'s print mode. It plays faster than it happened, and long output is cut or summed up. '
         '<a href="https://github.com/runnel-stream/runnel/tree/main/website/quickstart">The recordings</a>. '
         '<button type="button" class="replay" id="replay" hidden>Play again</button></p>')

QUICK_JS = """(function(){
  var root=document.getElementById('quick');if(!root)return;
  var still=window.matchMedia&&window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  var wins=[].slice.call(root.querySelectorAll('.term')),btn=document.getElementById('replay'),run=0;
  function wait(ms){return new Promise(function(r){setTimeout(r,ms);});}
  function reset(){wins.forEach(function(w,i){w.classList.toggle('idle',i>0);[].forEach.call(w.querySelectorAll('.tl'),function(l){l.classList.add('hid');var x=l.querySelector('.tx');if(!x.dataset.t){x.dataset.t=x.textContent;}});w.querySelector('.tbody').scrollTop=0;});}
  async function play(w,me){
    w.classList.remove('idle');var body=w.querySelector('.tbody'),ls=w.querySelectorAll('.tl');
    for(var i=0;i<ls.length;i++){
      if(me!==run)return;var l=ls[i],k=l.dataset.k,x=l.querySelector('.tx'),t=x.dataset.t;
      if(k==='cmd'||k==='ask'){x.textContent='';l.classList.remove('hid');l.classList.add('cur');await wait(350);
        var step=k==='ask'?3:1;for(var c=0;c<t.length;c+=step){if(me!==run)return;x.textContent=t.slice(0,c+step);body.scrollTop=body.scrollHeight;await wait(k==='ask'?24:32);}
        x.textContent=t;await wait(420);l.classList.remove('cur');}
      else{await wait(k==='slow'?1300:k==='tool'?420:k==='res'?300:k==='say'?600:k==='gap'?120:170);l.classList.remove('hid');}
      body.scrollTop=body.scrollHeight;}
    await wait(500);}
  async function start(){var me=++run;btn.hidden=true;reset();for(var i=0;i<wins.length;i++){await play(wins[i],me);if(me!==run)return;}btn.hidden=false;}
  if(still||!('IntersectionObserver' in window)){return;}
  reset();btn.addEventListener('click',start);
  var io=new IntersectionObserver(function(es){es.forEach(function(e){if(e.isIntersecting){io.disconnect();start();}});},{threshold:.35});io.observe(root);
})();"""

import json as _json

CATS = [("source", "Sources", "Start a stream."), ("transform", "Transforms", "Read records, write records."), ("sink", "Sinks", "End a stream.")]

def rills():
    out = []
    for f in sorted(glob.glob("../rills/*/descriptor.json")):
        d = _json.load(open(f))
        kinds = []
        for n in d.get("needs") or []:
            if n["kind"] not in kinds: kinds.append(n["kind"])
        d["kinds"] = kinds
        d["recipes"] = [r for r in RECIPES if d["name"] in r["rills"]]
        out.append(d)
    return out

RILL_LIST = rills()
KIND = {"gcp": "Google Cloud", "aws": "AWS", "static": "a password or token"}

def rill_card(d):
    return ('<a class="card" href="/rills/' + d["name"] + '"><div style="display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:8px"><h3>' + esc(d["title"]) +
            '</h3><span class="pill">' + d["category"] + '</span></div><p class="dim">' + esc(d["description"]) + '</p><p class="fact">' + d["name"] + "@" + d["version"] +
            ("  &middot;  " + " + ".join(d["kinds"]) if d["kinds"] else "") + '</p></a>')

def rill_cards(names=None, category=None):
    pick = [d for d in RILL_LIST if (category is None or d["category"] == category)]
    if names: pick = [next(d for d in RILL_LIST if d["name"] == n) for n in names]
    return "".join(rill_card(d) for d in pick)

def rill_page(d):
    pills = '<span class="pill">' + d["category"] + '</span><span class="pill">' + d["name"] + "@" + d["version"] + '</span>' + "".join('<span class="pill">needs ' + esc(KIND[k]) + '</span>' for k in d["kinds"])
    used = ""
    if d["recipes"]:
        used = ('<section class="tight"><div class="wrap"><h2>Recipes that use it</h2><div class="grid3">' +
                "".join('<a class="card" href="/recipes/' + r["name"] + '"><div style="display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:8px"><h3 style="margin:0">' + esc(r["title"]) + '</h3><span class="pill" style="white-space:nowrap">' + r["state"] + '</span></div><p class="dim">' + inline(r["summary"]) + '</p></a>' for r in d["recipes"]) + '</div></div></section>')
    return ('<section class="hero"><div class="wrap"><p class="kicker"><a href="/rills">Rills</a></p><h1>' + esc(d["title"]) + '</h1>'
            '<p class="lead">' + esc(d["description"]) + '</p><div class="pills">' + pills + '</div>'
            '<pre style="max-width:720px;margin-top:24px"><code><span class="c"># in a pipeline</span>\n- <span class="k">id</span>: my-node\n  <span class="k">rill</span>: ' + d["name"] + "@" + d["version"] +
            '\n<span class="c"># the image</span>\nghcr.io/runnel-stream/' + d["name"] + ":" + d["version"] + '</code></pre></div></section>'
            '<section><div class="wrap"><div class="md">' + md(d.get("docs") or "") + '</div></div></section>' + used +
            '<section class="tight"><div class="wrap"><div class="row" style="margin-top:0"><a class="btn" href="https://github.com/runnel-stream/runnel/tree/main/rills/' + d["name"] + '">Source on GitHub</a><a class="btn ghost" href="/rills">All rills</a></div></div></section>')

def rill_seo(d):
    desc = d["description"]
    return (d["title"] + " pipeline node (" + d["name"] + " rill) | Runnel", desc if len(desc) > 60 else desc + " A ready-made Runnel pipeline node with a typed config.")

def fill(html):
    html = html.replace('<span data-rill-count>Ready-made</span>', str(len(RILL_LIST)) + ' ready-made')
    html = html.replace('<div class="grid3" data-rills data-limit="6"></div>', '<div class="grid3">' + rill_cards(names=["sql", "kafka", "bigquery", "python", "pytorch", "s3-read"]) + '</div>')
    for cat, _, _ in CATS:
        html = html.replace('<div class="grid3" data-rills data-category="%s"></div>' % cat, '<div class="grid3">' + rill_cards(category=cat) + '</div>')
    assert "data-rills" not in html
    return html

def page(path, html, title, desc, js=""):
    return {"path": path, "layout": "main", "html": html, "css": "", "js": js, "seo": {"title": title, "description": desc}}

bundle = {
  "layouts": {"main": {"html": LAYOUT_HTML, "css": LAYOUT_CSS, "js": LAYOUT_JS}},
  "pages": [
    page("/", fill(HOME.replace("@@PARTS@@", PARTS).replace("@@PIPE@@", PIPE).replace("@@QUICK@@", QUICK)), "Runnel: the pipeline engine your AI agent can operate", "Runnel is a cloud-agnostic pipeline engine: data and GPU pipelines as plain containers on any Kubernetes, or on a laptop with Docker. Agents operate it through 45 built-in MCP tools. Your data stays in your cloud account.", QUICK_JS),
    page("/agents", AGENTS, "Agent-first pipelines | Runnel", "What an AI agent can do with a Runnel installation through its built-in MCP server, and what it cannot."),
    page("/security", SECURITY, "Your data stays in your cluster | Runnel", "Where records, checkpoints, history and credentials live when you run Runnel, and what we do not claim."),
    page("/rills", fill(RILLS), "%d pipeline nodes: SQL, Kafka, BigQuery, S3, dbt | Runnel rills" % len(RILL_LIST), "The catalogue of ready-made Runnel pipeline nodes: PostgreSQL and MySQL, BigQuery, Kafka, MongoDB, Redis, Elasticsearch, S3 and GCS, dbt, HTTP, Python, JavaScript, PyTorch, Slack, email and SFTP."),
    page("/recipes", RECIPES_INDEX, "Pipeline recipes: Postgres, BigQuery, Kafka, dbt | Runnel", "Ready-made Runnel pipelines for common data jobs: a first pipeline that needs no credential, an HTTP API or CSV files into PostgreSQL, PostgreSQL into BigQuery, Kafka into Elasticsearch, dbt with Slack alerts, and PyTorch batch inference from a queue."),
  ] + [page("/recipes/" + r["name"], recipe_page(r), r["title"] + " pipeline | Runnel recipes", r["summary"]) for r in RECIPES]
    + [page("/rills/" + d["name"], rill_page(d), *rill_seo(d)) for d in RILL_LIST]
    + [page("/docs", DOCS_INDEX, "Runnel docs: first pipeline, agents, recipes", "Start with Runnel: a first pipeline on your own machine with Docker, connecting a coding agent over MCP, and the recipe command. With links to the reference guides.")]
    + [page("/docs/" + d["name"], doc_page(d), d["title"] + " | Runnel docs", d["summary"]) for d in DOCS]
    + [page("/compare", COMPARE_INDEX, "Runnel vs Airflow, Dagster, Argo Workflows, Prefect, Modal", "Where Runnel is built differently from Airflow, Dagster, Argo Workflows, Prefect and Modal, and where each of them is the better choice.")]
    + [page("/compare/" + c["name"], compare_page(c), c["title"] + ": when to pick which", c["summary"]) for c in COMPARES],
  "publish": True,
  "note": "First build of the Runnel marketing site",
}
json.dump(bundle, open("bundle.json", "w"))
print(len(json.dumps(bundle)), [ (p["path"], len(p["html"])) for p in bundle["pages"]])
