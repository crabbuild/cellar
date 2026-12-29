#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Generate the documentation catalog, explorer, diagrams and crates.io READMEs.

check.py compares every file that outputs() returns with the one on disk.
"""
import html
import json
import os
from pathlib import Path
import re
import textwrap

from illustrations import illustrations, visual_catalog

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
REPOSITORY = 'crabbuild/cellule'
COPYRIGHT = '<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->\n\n'

# (file name, summary, readers). Titles come from each document's heading.
GUIDES = [
    ("overview", "What a cell is, when Cellule fits, and what it provides.", "builder platform team"),
    ("quickstart", "Run a counter, restart it to see durability, then package it.", "builder"),
    ("architecture", "SDK, host, decision core and durability, and one write from request to reply.", "builder platform"),
    ("cell-modeling", "Choose identities and boundaries, avoid hot cells, coordinate across cells.", "builder team"),
    ("sdk-and-lifetimes", "Handlers, context, transactions, background work and what survives a restart.", "builder"),
    ("storage-transactions", "Choose a storage API, keep changes atomic, migrate a schema.", "builder"),
    ("routing-rpc", "Find a cell's owner, make structured calls, resolve a lost reply.", "builder platform"),
    ("asynchronous-work", "Alarms, cron, queues and workflows: how to choose, retry and settle.", "builder operations"),
    ("integrations", "Outbound HTTP, Blob, sockets, containers, facets and loaders.", "builder platform"),
    ("embedding", "Run a node inside your own process: start, supervise and stop it.", "builder platform"),
    ("configuration", "Policies, flags and environment variables by area.", "platform operations"),
    ("packaging-deployment", "Build, verify, publish, install, roll out and roll back.", "platform operations team"),
    ("fleet-topology", "Choose a topology and know which failures it survives.", "platform operations"),
    ("security-tenancy", "Trust boundaries, credentials, authorization and tenant isolation.", "builder platform team"),
    ("observability", "Health endpoints, logs, metrics, traces and the signals to alert on.", "operations platform"),
    ("capacity-scaling", "Find what limits a node, measure your workload, spot hot cells.", "platform operations"),
    ("operations", "Start, check, roll, drain and stop nodes; handle a fenced node.", "operations"),
    ("recovery-backup", "What each failure can lose, how recovery works, how to run a drill.", "operations platform"),
    ("testing-qualification", "Which test to run for which change, and the commands CI runs.", "builder platform operations"),
    ("team-delivery", "Who owns what, and how to change a contract safely.", "team"),
    ("production-readiness", "What to prove before production, and how to prove it.", "builder platform operations team"),
    ("api-reference", "Public entry points by task, linked to their source.", "builder platform"),
    ("cli-reference", "Every command family with its purpose and key flags.", "builder platform operations"),
    ("glossary", "One definition per term.", "builder platform operations team"),
    ("documentation-maintenance", "What to write, the limits, and how to check a change.", "team"),
    ("event-delivery", "Publish, consume, deduplicate and acknowledge events.", "builder platform operations"),
    ("streaming-and-websockets", "Streaming responses, SSE and WebSockets in each language.", "builder platform"),
]

# Six steps per flow keep diagrams readable. A failure edge shows the outcome at
# one decision boundary, not a complete state machine.
FLOWS = [
    dict(id="routing", title="Request routing", guide="07-routing-rpc.md", kind="From a cell's name to its owner and back",
         steps=[
             ("Authenticate and name", "Application", "Authenticate the caller, authorize the operation, and derive the cell's name from a stable business identity. Cellule does not decide who may call."),
             ("Resolve the route", "Actor", "A namespace stub asks the actor which node owns the cell. A cached route is a hint, never proof of ownership."),
             ("Establish authority", "Owner or peer", "Forward to the live owner, or take ownership here and finish recovery first. Epochs keep a former owner's work from counting as the new owner's."),
             ("Admit the invocation", "Runtime", "The owner applies its node and cell limits, then creates a context that is bound to this activation."),
             ("Run the handler", "Compiled cell", "Read and change this cell's state through the context. Use one transaction for changes that belong together."),
             ("Release the reply", "Output gate", "The reply leaves after ownership and the durability proof are settled. If it is lost, retry with the same command ID.")],
         fail_at=2, failure=("No authority", "Refuse the call", "A failed lease, peer or recovery step never grants ownership. The caller gets an error, and checks the command's receipt before it assumes anything about the result.")),
    dict(id="write", title="Write durability", guide="06-storage-transactions.md", kind="From a command to a proven reply",
         steps=[
             ("Validate the command", "Application", "Authenticate, validate the payload, and look up the command ID. A receipt binds each ID to its request and its result."),
             ("Commit to SQLite", "Cell storage", "Change state and store the receipt in one transaction. The commit is local, so the caller does not hear of it yet."),
             ("Capture the write", "LTX replication", "Copy the committed pages from the SQLite write-ahead log into an LTX segment, and note the position that needs proof."),
             ("Prove durability", "Bucket, peers or quorum", "Bucket mode waits for the object-store upload. Fleet mode waits for follower disks, or for the bucket instead. A Raft cell waits for a majority of voters, or for its archive."),
             ("Check authority", "Output gate", "Confirm that this node still owns the cell in this epoch, and that the proof covers the write. A fenced node cannot answer."),
             ("Release the reply", "Client", "The client receives the result. If the reply is lost, the write may still have survived: retry the same command ID to read its receipt.")],
         fail_at=3, failure=("No proof", "No success reply", "Cellule does not report success without proof. The local change may still exist, so the caller resolves the outcome through the command's receipt.")),
    dict(id="recovery", title="Recovery and startup", guide="18-recovery-backup.md", kind="How a node starts after a crash",
         steps=[
             ("Validate and lock", "Node", "Check the configuration and lock the data directory, so that no second process can use it."),
             ("Find the predecessor", "Lease and log", "Read this node's previous generation and the log history that may hold acknowledged writes."),
             ("Recover its log", "Durability", "Bring the predecessor's complete history to the bucket before this process replaces its lease."),
             ("Take the node lease", "Object store", "Write the new lease with a conditional request, which succeeds only if no other process got there first."),
             ("Restore cells on demand", "Runtime and LTX", "A cell restores its own state when it is first called, under its own ownership record and a new epoch."),
             ("Check readiness", "Operator", "Send traffic once the readiness endpoint and a business probe both pass. A running process alone does not prove recovery.")],
         fail_at=2, failure=("Recovery incomplete", "Keep the predecessor", "A node never replaces a generation that it could not recover. Keep traffic away, keep the logs, and fix the store, peer, credential or disk problem.")),
    dict(id="deployment", title="Native deployment", guide="12-packaging-deployment.md", kind="From source code to running nodes",
         steps=[
             ("Build the executable", "cellule build", "Compile the application's registered cells for one target with locked dependencies. A JavaScript engine in the dependency graph fails the build unless the project opts in."),
             ("Verify the package", "Package manifest", "Check the format, host protocol, target, executable digest and size, assets and configuration."),
             ("Publish the package", "cellule deploy", "Upload the package, then move the deployment pointer. A running node adopts it only if the package names that node's exact executable."),
             ("Install the executable", "cellule install", "Download and verify the executable for one target into a new path. An existing file is never overwritten."),
             ("Roll out gradually", "Your supervisor", "Start the new executable on a few nodes, check compatibility and failure handling, then continue. Cellule leaves process supervision to you."),
             ("Observe and keep", "Operator", "Watch readiness, business probes and shutdown reports. Keep the previous package until the new one has proved itself.")],
         fail_at=4, failure=("A check fails", "Stop the rollout", "Halt, and keep the failed package for diagnosis. Roll back only if the older version can read the current data and talk to its peers. Otherwise fix forward.")),
    dict(id="async", title="Event delivery", guide="26-event-delivery.md", kind="From a transaction to an acknowledged batch",
         steps=[
             ("Commit state and event", "Source cell", "One transaction stores the business change and the event. Both commit, or neither does."),
             ("Append to the stream", "Framework dispatch", "A durable wake resumes delivery after a crash. The stream appends each source's events in order and skips the ones it already has."),
             ("Lease a batch", "Named subscription", "next returns a bounded batch and its receipt. The subscription's checkpoint does not move yet."),
             ("Apply the effect", "Consumer transaction", "Record the event in the inbox and change local state in one transaction. A repeated delivery then has no second effect."),
             ("Prove the effect", "Storage sync", "db.sync waits until the local effect is durable, before the remote checkpoint moves."),
             ("Acknowledge the batch", "Subscription checkpoint", "batch.ack settles exactly that batch. If its reply is lost, send the same receipt again.")],
         fail_at=4, failure=("Outcome unknown", "Reuse the receipt", "Keep the receipt and ask again. A redelivered event finds its inbox record and changes nothing. An external system needs its own idempotency key.")),
    dict(id="shutdown", title="Graceful shutdown", guide="17-operations.md", kind="Handoff and Preserve share these phases",
         steps=[
             ("Stop new work", "Ingress", "Choose Handoff when the node is leaving, or Preserve when the same node will restart. New public requests are refused, and accepted ones continue."),
             ("Drain events", "Application", "Wait for handlers, their wait_until work, nested calls, alarms, and events from older generations."),
             ("Drain cells", "Actor and runtime", "Finish queued dispatches. Handoff then releases the cells, and Preserve keeps them for the restart."),
             ("Settle durability", "Durability owner", "Quiesce the node log and close local durability. Preserve also prepares a clean reload."),
             ("Close and join", "Execution domain", "Stop the remaining tasks and join them. Keep both executors alive until this returns."),
             ("Read the report", "Your supervisor", "A graceful stop has every phase complete, nothing pending and no expired budget. A zero exit code alone does not prove that.")],
         fail_at=2, failure=("Budget expires", "Report what is left", "The report names the unfinished phases and the pending work. The domain still closes, and normal recovery takes over once the lease expires.")),
]

def esc(value):
    return html.escape(str(value), quote=True)

def svg_start(title, description, width=1200, height=900):
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img" aria-labelledby="title desc">
<title id="title">{esc(title)}</title><desc id="desc">{esc(description)}</desc>
<defs>
<pattern id="grid" width="40" height="40" patternUnits="userSpaceOnUse"><path d="M40 0H0V40" fill="none" stroke="#1e293b" stroke-width=".5"/></pattern>
<marker id="arrow" markerWidth="10" markerHeight="7" refX="9" refY="3.5" orient="auto"><path d="M0 0L10 3.5L0 7Z" fill="#94a3b8"/></marker>
<marker id="alert-arrow" markerWidth="10" markerHeight="7" refX="9" refY="3.5" orient="auto"><path d="M0 0L10 3.5L0 7Z" fill="#fb7185"/></marker>
</defs>
<style>
text {{ font-family: 'SF Mono', 'Cascadia Code', Menlo, monospace; fill:#e2e8f0; }}
.title {{font-size:26px;font-weight:700}} .subtitle {{font-size:13px;fill:#cbd5e1}}
.name {{font-size:16px;font-weight:600}} .label {{font-size:12px;fill:#cbd5e1}}
.edge {{fill:none;stroke:#94a3b8;stroke-width:1.6;marker-end:url(#arrow)}}
.node,.control {{cursor:pointer}} .node:focus .surface,.control:focus rect {{stroke:#fff;stroke-width:3}}
.node.active .surface {{stroke:#60a5fa;stroke-width:3;fill:#1e3a5f}}
.node.visited .surface {{stroke:#34d399}} .control:hover rect {{fill:#334155}}
.control[aria-disabled="true"] {{opacity:.45}} .error.active .surface {{stroke:#fb7185;fill:#4c1528}}
</style>
<rect width="100%" height="100%" fill="#0f172a"/><rect width="100%" height="100%" fill="url(#grid)"/>
'''

COLORS = {"cyan": ("#143343", "#22d3ee"), "green": ("#14392f", "#34d399"),
          "violet": ("#302446", "#a78bfa"), "amber": ("#3d3020", "#fbbf24"),
          "slate": ("#1e293b", "#94a3b8"), "rose": ("#3f1c2e", "#fb7185")}

def box(x, y, w, title, subtitle, color="cyan", h=70, attrs=""):
    fill, stroke = COLORS[color]
    name_size = min(16, (w - 24) / max(1, len(title)) / .62)
    label_size = min(12, (w - 24) / max(1, len(subtitle)) / .62)
    return f'''<g {attrs}><rect x="{x}" y="{y}" width="{w}" height="{h}" rx="7" fill="#0f172a"/>
<rect class="surface" x="{x}" y="{y}" width="{w}" height="{h}" rx="7" fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>
<text class="name" style="font-size:{name_size:.2f}px" x="{x+w/2}" y="{y+29}" text-anchor="middle">{esc(title)}</text>
<text class="label" style="font-size:{label_size:.2f}px" x="{x+w/2}" y="{y+50}" text-anchor="middle">{esc(subtitle)}</text></g>'''

def lines(text, x, y, width=47, size=16, gap=26, cls=""):
    wrapped = textwrap.wrap(text, width=width)
    return f'<text x="{x}" y="{y}" font-size="{size}" class="{cls}">' + "".join(
        f'<tspan x="{x}" dy="{0 if i==0 else gap}">{esc(line)}</tspan>' for i, line in enumerate(wrapped)) + '</text>'

def edge(path, label="", x=0, y=0, alert=False):
    extra = ' stroke="#fb7185" stroke-dasharray="6 4" marker-end="url(#alert-arrow)"' if alert else ''
    # Inline style overrides class-defined defaults for alert edges.
    if alert:
        extra = ' style="stroke:#fb7185;stroke-dasharray:6 4;marker-end:url(#alert-arrow)"'
    return f'<path class="edge" d="{path}"{extra}/>' + (
        f'<text class="label" x="{x}" y="{y}" text-anchor="middle">{esc(label)}</text>' if label else '')

def flow_svg(flow):
    result = svg_start(flow["title"], "Interactive conceptual flow. Tab to a node or control and press Enter or Space; arrows change the step. A static image shows the same labeled path.").replace('role="img"', 'role="group"', 1)
    result += f'<text class="title" x="40" y="48">{esc(flow["title"])}</text><text class="subtitle" x="40" y="79">{esc(flow["kind"])}</text>'
    result += '<rect x="30" y="108" width="600" height="704" rx="12" fill="none" stroke="#334155" stroke-dasharray="8 4"/>'
    for i in range(5):
        y = 140 + i * 115
        result += edge(f'M210 {y+70}V{y+115}', "continue" if i == 0 else "", 270, y+96)
    fy = 140 + flow["fail_at"] * 115
    result += edge(f'M360 {fy+35}H400', "failure", 470, fy-16, True)
    for i, (title, subtitle, detail) in enumerate(flow["steps"]):
        attrs = f'id="step-{i}" class="node" tabindex="0" role="button" aria-pressed="{str(i == 0).lower()}" aria-label="Step {i+1}: {esc(title)}" data-step="{i}"'
        result += box(60, 140+i*115, 300, title, f'{i+1} · {subtitle}', "violet" if i in (1, 3) else "cyan", attrs=attrs)
    result += box(400, fy, 200, flow["failure"][0], flow["failure"][1], "rose",
                  attrs='id="failure-node" class="node error" tabindex="0" role="button" aria-pressed="false" aria-label="Inspect failure branch" data-step="failure"')
    first = flow["steps"][0]
    result += '<rect x="660" y="108" width="510" height="704" rx="12" fill="#152135" stroke="#334155"/>'
    # An image in Markdown never runs the script, so it shows a note for every step.
    result += '<g id="notes">'
    for i, (_, _, detail) in enumerate(flow["steps"]):
        result += lines(detail, 690, 152 + i*115, width=58, size=13, gap=20)
    result += '</g><g id="inspector" display="none">'
    result += '<text class="label" x="690" y="151">STEP INSPECTOR</text><text id="step-number" class="subtitle" x="690" y="185" role="status" aria-live="polite">Step 1 of 6</text>'
    result += f'<text id="step-title" class="name" x="690" y="226">{esc(first[0])}</text>'
    result += lines(first[2], 690, 272, width=43, gap=28).replace('<text ', '<text id="detail" ', 1)
    result += '<text class="label" x="690" y="540">Click a node, or Tab + Enter.</text><text class="label" x="690" y="563">Arrow keys step through the main path.</text>'
    for ident, title, x, y, w in [('prev', 'Previous', 690, 600, 140), ('next', 'Next', 850, 600, 140),
                                  ('reset', 'Reset', 690, 666, 140), ('failure', 'Inspect failure', 850, 666, 280)]:
        result += f'<g id="{ident}" class="control" role="button" tabindex="0" aria-label="{title}"><rect x="{x}" y="{y}" width="{w}" height="46" rx="6" fill="#1e293b" stroke="#64748b"/><text x="{x+w/2}" y="{y+29}" font-size="15" text-anchor="middle">{title}</text></g>'
    result += f'<a href="../{esc(flow["guide"])}" target="_top"><text x="690" y="766" fill="#22d3ee" font-size="14" text-decoration="underline">Open the related guide →</text></a></g>'
    result += '<text class="label" x="40" y="852">Cyan: application / execution · Violet: persistence / proof · Rose: failure outcome</text>'
    result += '<text class="label" x="40" y="876">A conceptual path. The related guide has the details and limits.</text>'
    data = json.dumps({"steps": flow["steps"], "failure": flow["failure"]}, ensure_ascii=True).replace('</', '<\\/')
    result += '''<script><![CDATA[
(() => {
  const model = DATA;
  let selected = 0;
  const nodes = Array.from(document.querySelectorAll('[data-step]'));
  const root = document.documentElement;
  document.getElementById('notes').setAttribute('display', 'none');
  document.getElementById('inspector').removeAttribute('display');
  function select(value) {
    selected = value;
    const failed = value === 'failure';
    const entry = failed ? model.failure : model.steps[value];
    nodes.forEach(node => {
      const id = node.dataset.step;
      node.classList.toggle('active', id === String(value));
      node.classList.toggle('visited', !failed && id !== 'failure' && Number(id) < value);
      node.setAttribute('aria-pressed', String(id === String(value)));
    });
    document.getElementById('step-number').textContent = failed ? 'Failure branch' : `Step ${value+1} of ${model.steps.length}`;
    document.getElementById('step-title').textContent = entry[0];
    const detail = document.getElementById('detail');
    detail.replaceChildren();
    const words = entry[2].split(' ');
    const wrapped = []; let line = '';
    words.forEach(word => {
      if ((line + ' ' + word).trim().length > 43 && line) { wrapped.push(line); line = word; }
      else { line = (line + ' ' + word).trim(); }
    });
    if (line) wrapped.push(line);
    wrapped.forEach((line, i) => {
      const span = document.createElementNS('http://www.w3.org/2000/svg', 'tspan');
      span.setAttribute('x', '690'); span.setAttribute('dy', i ? '28' : '0');
      span.textContent = line; detail.appendChild(span);
    });
    document.getElementById('prev').setAttribute('aria-disabled', String(!failed && value === 0));
    document.getElementById('next').setAttribute('aria-disabled', String(!failed && value === model.steps.length-1));
    root.setAttribute('data-selected-step', String(value));
  }
  function bind(node, action) {
    node.addEventListener('click', action);
    node.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); action(); }
    });
  }
  nodes.forEach(node => bind(node, () => select(node.dataset.step === 'failure' ? 'failure' : Number(node.dataset.step))));
  bind(document.getElementById('prev'), () => select(selected === 'failure' ? 0 : Math.max(0, selected-1)));
  bind(document.getElementById('next'), () => select(selected === 'failure' ? 0 : Math.min(model.steps.length-1, selected+1)));
  bind(document.getElementById('reset'), () => select(0));
  bind(document.getElementById('failure'), () => select('failure'));
  root.addEventListener('keydown', event => {
    if (['ArrowDown','ArrowRight','ArrowUp','ArrowLeft','Home','End'].includes(event.key)) {
      event.preventDefault();
      const n = typeof selected === 'number' ? selected : 0;
      select(event.key === 'Home' ? 0 : event.key === 'End' ? model.steps.length-1 :
        Math.max(0, Math.min(model.steps.length-1, n + (['ArrowDown','ArrowRight'].includes(event.key) ? 1 : -1))));
    }
  });
  select(0);
})();
]]></script></svg>'''.replace('DATA;', data + ';')
    return result

def static_diagrams():
    diagrams = {}
    s = svg_start("Cellule: durable business cells", "Conceptual component responsibilities and main request, decision and durability relationships.", height=820)
    s += '<rect x="30" y="195" width="1140" height="340" rx="12" fill="none" stroke="#fbbf24" stroke-dasharray="8 4"/><text class="label" x="55" y="224">NODE EXECUTION DOMAIN · captured policy and owned tasks</text>'
    s += edge('M250 145H400', 'ingress', 320, 127) + edge('M650 145H800', 'invoke', 725, 127)
    s += edge('M525 180V260') + edge('M950 180V260') + edge('M650 295H800', 'dispatch', 725, 278)
    s += edge('M525 330V410', 'decisions', 590, 368) + edge('M950 330V410', 'commit', 1005, 368)
    s += edge('M950 480V590') + edge('M800 625H650', 'proof request', 725, 608) + edge('M400 625H250', 'CAS / upload', 320, 608)
    s += box(50,110,200,'Client / edge','Public authentication','cyan')
    s += box(400,110,250,'Native application','Compiled Rust factories','cyan')
    s += box(800,110,300,'HTTP / RPC bindings','Context and event authority','green')
    s += box(400,260,250,'Serial actor','Effects + completion events','green')
    s += box(800,260,300,'Runtime / cells','Generations and input gates','green')
    s += box(400,410,250,'cellule-logic','Pure decisions, no I/O','amber')
    s += box(800,410,300,'SQLite + cellule-ltx','Commit capture and restore','violet')
    s += box(50,590,200,'Object store','Ownership / LTX / logs','violet')
    s += box(400,590,250,'Fleet / durability','Leases and peer proofs','violet')
    s += box(800,590,300,'Output gate','Proof before visible success','rose')
    s += '<text class="title" x="40" y="45">Cellule: durable business cells</text><text class="subtitle" x="40" y="77">Conceptual relationships, not an exhaustive import graph or timing sequence</text>'
    s += lines('SDK: application-facing contracts · cellule-native: engine-independent owned values',40,727,width=110,size=14,gap=24)
    s += '<text class="label" x="40" y="778">Cyan: callers · Green: execution · Violet: persistence · Amber: policy · Rose: output safety</text></svg>'
    diagrams['architecture'] = s

    s = svg_start('Cells: local atomicity, explicit coordination', 'An order cell and an inventory cell each keep their own transactions. A workflow coordinates them with command IDs and receipts.', height=720)
    s += '<rect x="30" y="150" width="430" height="350" rx="12" fill="none" stroke="#22d3ee" stroke-dasharray="8 4"/><rect x="740" y="150" width="430" height="350" rx="12" fill="none" stroke="#34d399" stroke-dasharray="8 4"/>'
    s += edge('M400 235H800','command ID + receipt',600,210) + edge('M955 290V390') + edge('M245 290V390')
    s += edge('M245 460V615H450') + edge('M750 615H955V460','replay-safe calls',1020,555)
    s += box(90,200,310,'Order cell','tenant / order identity','cyan',h=90)
    s += box(800,200,310,'Inventory cell','tenant / SKU / location','green',h=90)
    s += box(90,390,310,'Order SQLite','State + command receipts','violet')
    s += box(800,390,310,'Inventory SQLite','Stock invariant + receipts','violet')
    s += box(450,580,300,'Workflow / outbox','Intent, retry, compensation','amber')
    s += '<text class="title" x="40" y="45">Cells: local atomicity, explicit coordination</text><text class="subtitle" x="40" y="77">An order and its stock · Cellule has no transaction across cells</text>'
    s += '<text class="label" x="55" y="178">TRANSACTION BOUNDARY A</text><text class="label" x="765" y="178">TRANSACTION BOUNDARY B</text><text class="label" x="40" y="685">State invariants stay local. Cross-cell and external effects require an application protocol.</text></svg>'
    diagrams['cell-boundaries'] = s

    s = svg_start('Fleet: nodes in separate failure domains', 'Three nodes in separate failure domains sit behind one ingress, share an object store and reach each other over an authenticated peer network.', height=780)
    for x, label in [(40,'FAILURE DOMAIN A'),(430,'FAILURE DOMAIN B'),(820,'FAILURE DOMAIN C')]:
        s += f'<rect x="{x}" y="250" width="340" height="280" rx="12" fill="none" stroke="#fbbf24" stroke-dasharray="8 4"/><text class="label" x="{x+20}" y="278">{label}</text>'
        s += edge(f'M600 200V230H{x+170}V310') + edge(f'M{x+170} 380V440') + edge(f'M{x+170} 500V555H600V610')
    s += box(440,130,320,'Authenticated ingress','Load balance + business probes','cyan')
    for x, label in [(70,'Node A'),(460,'Node B'),(850,'Node C')]:
        s += box(x,310,280,label,'Owner / runtime / peer auth','green') + box(x,440,280,'Persistent local disk','SQLite + follower / node logs','violet',h=60)
    s += box(400,610,400,'Shared object-store authority','Conditional ownership, LTX and recovery','violet',h=90)
    s += '<text class="title" x="40" y="45">Fleet: nodes in separate failure domains</text><text class="subtitle" x="40" y="77">Nodes share an object store and an authenticated peer network</text>'
    s += '<text class="label" x="40" y="747">Peers copy logs to each other. Test any store, network or disk failure that can span domains.</text></svg>'
    diagrams['fleet-topology'] = s

    s = svg_start('Teams: evidence travels with the release', 'A loop from domain contract to implementation, qualification, rollout, operation and review.', height=650)
    for path in ['M330 220H430','M760 220H860','M1025 255V390','M860 425H760','M430 425H330','M165 390V255']:
        s += edge(path)
    for x,y,w,title,sub,c in [(40,185,290,'Domain contract','Invariant, identity and owner','cyan'),(430,185,330,'Native vertical slice','Receipts, schema and tests','green'),(860,185,290,'Release qualification','Exact artifact + failure evidence','amber'),(860,390,290,'Controlled rollout','Readiness + complete drain','green'),(430,390,330,'Operate and recover','SLO, command ledger, restore','violet'),(40,390,290,'Review observations','Incidents and changed assumptions','rose')]:
        s += box(x,y,w,title,sub,c)
    s += '<text class="title" x="40" y="45">Teams: evidence travels with the release</text><text class="subtitle" x="40" y="77">A passing build is one input to a go or no-go decision</text>'
    s += '<text class="label" x="40" y="556">Each boundary needs a named owner, versioned contract and reviewable evidence.</text><text class="label" x="40" y="588">Failed qualification remains visible. Runtime observations feed the next contract and test.</text></svg>'
    diagrams['team-delivery'] = s
    return diagrams

# (path, summary, category) for documents outside the numbered guides and docs/design/.
OTHERS = [
    ('README.md', 'Every document, by task and by reader.', 'Reference'),
    ('adr/README.md', 'When to record a decision, and the decisions so far.', 'Decision'),
    ('adr/001-native-applications.md', 'Applications compile into native executables.', 'Decision'),
    ('adr/002-cell-authority-and-proof.md', 'One owner per cell, and no reply without durability proof.', 'Decision'),
    ('adr/003-explicit-host-lifetimes.md', 'Hosts pass configuration in and receive outcomes back.', 'Decision'),
    ('adr/004-embedded-python.md', 'Trusted CPython runs inside the native host.', 'Decision'),
    ('adr/005-embedded-javascript.md', 'JavaScript and TypeScript run in embedded V8 or Node.js.', 'Decision'),
    ('templates/application-brief.md', 'Define the domain, workload, correctness and recovery needs.', 'Template'),
    ('templates/service-contract.md', 'Publish identity, calls, retries and compatibility rules.', 'Template'),
    ('templates/release-checklist.md', 'Check an exact release before it ships.', 'Template'),
    ('templates/incident-record.md', 'Keep the facts of an incident and its recovery.', 'Template'),
]
READERS = ['builder', 'platform', 'operations', 'team']

def heading(path):
    """A document's own heading is its title everywhere."""
    match = re.search(r'^# (.+)$', (DOCS / path).read_text(), re.M)
    if not match:
        raise ValueError(f'{path}: a document needs a heading')
    return match[1].replace('`', '')

def purpose(path):
    match = re.search(r'^Purpose: (.+(?:\n.+)*)', (DOCS / path).read_text(), re.M)
    if not match:
        raise ValueError(f'{path}: a design document needs a Purpose line')
    return re.sub(r'\[([^]]+)\]\([^)]+\)', r'\1', ' '.join(match[1].splitlines())).replace('`', '')

def catalog():
    entries = [(f'{n:02}-{slug}.md', summary, readers.split(), 'Guide' if n not in (22, 23, 24, 25) else 'Reference')
               for n, (slug, summary, readers) in enumerate(GUIDES, 1)]
    entries += [(path, summary, READERS, category) for path, summary, category in OTHERS]
    for file in sorted((DOCS / 'design').rglob('*.md')):
        path = file.relative_to(DOCS).as_posix()
        entries.append((path, purpose(path), READERS, 'Design'))
    return dict(schema_version=1,
                documents=[dict(path=path, title=heading(path), summary=summary, roles=readers, category=category)
                           for path, summary, readers, category in entries],
                visuals=visual_catalog(),
                flows=[{key: flow[key] for key in ('id', 'title', 'guide', 'kind')} for flow in FLOWS])

def crates_io_readme(readme):
    """The README that crates.io shows, where a relative link has nothing to resolve against."""
    version = re.search(r'^version = "([^"]+)"$', readme.with_name('Cargo.toml').read_text(), re.M)[1]
    folder = readme.parent.relative_to(ROOT).as_posix()

    def absolute(target, image):
        if target.startswith('#') or re.match(r'[a-z][a-z0-9+.-]*:', target):
            return target
        path, mark, fragment = target.partition('#')
        path = os.path.normpath(f'{folder}/{path}')
        if image:
            base = f'https://raw.githubusercontent.com/{REPOSITORY}/v{version}'
        else:
            kind = 'tree' if (ROOT / path).is_dir() else 'blob'
            base = f'https://github.com/{REPOSITORY}/{kind}/v{version}'
        return f'{base}/{path}{mark}{fragment}'

    def convert(text):
        text = re.sub(r'(!?)\[((?:[^\[\]]|\[[^\]]*\])*)\]\(([^)\s]+)\)',
                      lambda m: f'{m[1]}[{m[2]}]({absolute(m[3], bool(m[1]))})', text)
        return re.sub(r'(<(img|a)\b[^>]*\b(?:src|href)=")([^"]+)',
                      lambda m: m[1] + absolute(m[3], m[2] == 'img'), text)

    # Leave fenced code alone: indexing and calls can look like links.
    parts = re.split(r'(^```.*?^```[ \t]*$)', readme.read_text(), flags=re.M | re.S)
    return ''.join(part if index % 2 else convert(part) for index, part in enumerate(parts))

def outputs():
    """Map every generated file to its content."""
    diagrams = {**static_diagrams(), **illustrations(), **{f'{flow["id"]}-flow': flow_svg(flow) for flow in FLOWS}}
    files = {DOCS / 'diagrams' / f'{slug}.svg': COPYRIGHT + svg + '\n' for slug, svg in diagrams.items()}
    data = catalog()
    files[DOCS / 'catalog.json'] = json.dumps(data, indent=2, ensure_ascii=False) + '\n'
    serialized = json.dumps(data, ensure_ascii=True).replace('</', '<\\/')
    template = (ROOT / 'tools/docs/explorer.html').read_text()
    files[DOCS / 'index.html'] = template.replace('/*CATALOG*/null', serialized)
    for published in sorted((ROOT / 'crates').glob('*/README.crates.io.md')):
        files[published] = crates_io_readme(published.with_name('README.md'))
    return files

def build():
    files = outputs()
    for path, content in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    print(f'Wrote {len(files)} generated files.')

if __name__ == '__main__':
    build()
