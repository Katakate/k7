"""The three k7 README diagrams: arch, life and xnode."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from common import *

def save(name, title, search, h1, svg):
    os.makedirs(os.path.join(HERE, name), exist_ok=True)
    open(os.path.join(HERE, name, 'index.html'), 'w').write(page(title, search, h1, '', svg, sid=name))

def arrow(x1, y1, x2, y2, c, label='', lx=None, ly=None, anchor='start'):
    s = line(x1, y1, x2, y2, f'var(--{c})', 2.5, mk=c)
    if label:
        s += text(lx if lx is not None else x1 + 10, ly if ly is not None else (y1 + y2) / 2 + 5,
                  label, 13, 800, f'var(--{c})', anchor, mono=True, halo=True)
    return s

# 1. Controller and nodes ---------------------------------------------------
W, H = 1160, 640
o = f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="k7 architecture. The Kubernetes API holds the k7 resources next to the agent-sandbox Sandbox. The k7 controller runs one reconciler per feature and two admission webhooks, and writes the egress policy as a CiliumNetworkPolicy or a NetworkPolicy. On each node, a node agent drives the k7d daemon through the k7d driver over gRPC, and reports usage as Prometheus metrics and CloudEvents. Each sandbox pod is a k7d microVM, on RuntimeClass k7-fc or k7.">'
o += defs(['k', 'g', 'a', 'v', 'x'])
o += box(20, 20, 1120, 96, 'var(--x)', 'var(--xf)')
o += logo('kubernetes', 44, 33, 26)
o += text(78, 52, 'Kubernetes API', 17)
o += pills(44, 70, ['SandboxRuntime', 'SandboxSnapshot', 'SandboxFork', 'SandboxGroup', 'EgressPolicy', 'SnapshotClass', 'RuntimeProfile'], 'var(--a)')
o += logo_pill(240, 32, 'agent-sandbox: Sandbox', 'var(--x)', 'agent-sandbox', 'dark')[0]

o += box(20, 160, 420, 460, 'var(--a)', 'var(--af)')
o += text(44, 194, 'k7 controller', 18, 800, 'var(--a)')
o += text(44, 222, 'one reconciler per feature', 13.5, 700, 'var(--mute)', mono=True)
recs = [['pause', 'snapshot', 'suspend'], ['fork', 'sandbox groups', 'placement'], ['egress', 'replication', 'sandbox runtime']]
for i, row in enumerate(recs):
    o += pills(44, 238 + i * 36, row, 'var(--a)')
o += text(44, 368, 'admission webhooks', 13.5, 700, 'var(--mute)', mono=True)
o += pills(44, 380, ['egress start gate', 'suspend'], 'var(--a)')
o += text(44, 444, 'a sandbox waits until its egress', 13.5, 700, 'var(--ink)')
o += text(44, 464, 'policy is in place', 13.5, 700, 'var(--ink)')
o += text(44, 512, 'egress policy is written as', 13.5, 700, 'var(--mute)', mono=True)
cnp, w = logo_pill(44, 524, 'CiliumNetworkPolicy', 'var(--v)', 'cilium', 'light')
o += cnp + pills(44 + w + 8, 524, ['IP ranges · domains'], 'var(--v)')
o += pills(44, 560, ['NetworkPolicy', 'IP ranges'], 'var(--v)')
o += arrow(225, 118, 225, 158, 'a', 'watch · write', 235, 144)

def node(x, name):
    s = box(x, 160, 330, 460, 'var(--g)', 'var(--gf)')
    s += text(x + 22, 194, name, 18, 800, 'var(--g)')
    s += box(x + 20, 212, 290, 64, 'var(--a)', 'var(--bg)', rx=9, sw=2)
    s += text(x + 36, 240, 'k7 node agent', 15)
    s += text(x + 36, 262, 'capabilities · usage', 12.5, 700, 'var(--mute)', mono=True)
    s += line(x + 165, 278, x + 165, 300, 'var(--a)', 2.5, mk='a')
    s += box(x + 20, 302, 290, 44, 'var(--a)', 'var(--bg)', rx=9, sw=2)
    s += text(x + 36, 330, 'k7d driver · gRPC', 15)
    s += line(x + 165, 348, x + 165, 370, 'var(--g)', 2.5, mk='g')
    s += box(x + 20, 372, 290, 44, 'var(--g)', 'var(--bg)', rx=9, sw=2)
    s += text(x + 36, 400, 'k7d daemon', 15)
    s += line(x + 165, 418, x + 165, 440, 'var(--g)', 2.5, mk='g')
    for i, rc in enumerate(['k7-fc', 'k7-fc', 'k7']):
        yy = 442 + i * 40
        s += box(x + 20, yy, 290, 32, 'var(--g)', 'var(--gf)', rx=8, sw=1.8)
        s += text(x + 36, yy + 21, 'sandbox pod · microVM', 13.5, 700, 'var(--ink)')
        s += text(x + 296, yy + 21, rc, 13, 800, 'var(--g)', 'end', mono=True)
        if rc == 'k7-fc':
            s += logo('firecracker', x + 296 - len(rc) * 7.8 - 26, yy + 5, 22)
    s += text(x + 22, 586, 'usage →', 12.5, 800, 'var(--mute)', mono=True)
    s += logo('prometheus', x + 83, 571, 20)
    s += text(x + 106, 586, 'Prometheus ·', 12.5, 800, 'var(--mute)', mono=True)
    s += logo('cloudevents', x + 200, 571, 20)
    s += text(x + 223, 586, 'CloudEvents', 12.5, 800, 'var(--mute)', mono=True)
    return s

o += node(460, 'node')
o += node(810, 'node')
o += arrow(625, 118, 625, 158, 'a')
o += arrow(975, 118, 975, 158, 'a')
o += text(990, 144, 'watch · status', 13, 800, 'var(--a)', mono=True, halo=True)
o += '</svg>'
save('arch', 'k7 architecture', 'k7 controller, node agent, k7d driver and k7d on each node.', 'What runs where', o)

# 2. Life of a sandbox -----------------------------------------------------
W, H = 1160, 560
o = f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="The life of a k7 sandbox. A running sandbox can be paused and resumed with its memory kept. A snapshot records memory and disks; suspend stops the VM and frees the node, and resume starts it again from the snapshot. A fork turns one snapshot into many sandboxes, each with new kernel randomness, a new machine ID and new SSH host keys. A sandbox group is forked from one cut taken at one instant.">'
o += defs(['k', 'g', 'a', 'v', 'x'])

def state(x, y, w, title, sub, c):
    s = box(x, y, w, 74, f'var(--{c})', f'var(--{c}f)')
    s += text(x + 18, y + 30, title, 16)
    s += text(x + 18, y + 54, sub, 12.5, 700, 'var(--mute)', mono=True)
    return s

o += text(20, 30, 'pause', 15, 800, 'var(--ink)')
o += state(20, 44, 250, 'running', 'sandbox pod in a microVM', 'g')
o += state(380, 44, 330, 'paused', 'processes, files, connections kept', 'k')
o += arrow(272, 70, 376, 70, 'k', 'pause', 290, 62)
o += line(376, 96, 272, 96, 'var(--k)', 2.5, mk='k')
o += text(290, 114, 'resume', 13, 800, 'var(--k)', mono=True)

o += text(20, 172, 'snapshot and suspend', 15, 800, 'var(--ink)')
o += state(20, 186, 200, 'running', 'on its node', 'g')
o += state(300, 186, 250, 'snapshot', 'memory + disks', 'v')
o += state(630, 186, 250, 'suspended', 'VM stopped, node freed', 'x')
o += state(960, 186, 180, 'running', 'same memory', 'g')
o += arrow(222, 223, 296, 223, 'v')
o += arrow(552, 223, 626, 223, 'x')
o += arrow(882, 223, 956, 223, 'g')
o += text(259, 280, 'SandboxSnapshot', 12.5, 800, 'var(--v)', 'middle', mono=True)
o += text(589, 280, 'suspend', 12.5, 800, 'var(--x)', 'middle', mono=True)
o += text(919, 280, 'resume', 12.5, 800, 'var(--g)', 'middle', mono=True)

o += text(20, 336, 'fork', 15, 800, 'var(--ink)')
o += state(20, 362, 220, 'snapshot', 'or a running sandbox', 'v')
for i in range(3):
    yy = 312 + i * 56
    o += box(330, yy, 270, 46, 'var(--g)', 'var(--gf)')
    o += text(348, yy + 29, f'copy {i + 1}', 15)
    o += pills(430, yy + 10, ['new identity'], 'var(--g)')
    o += path(f'M242 399 C 290 399, 290 {yy + 23}, 326 {yy + 23}', 'var(--g)', 2.5, mk='g')
o += text(330, 508, 'new kernel randomness · machine ID · SSH host keys', 12.5, 800, 'var(--mute)', mono=True)

o += text(660, 336, 'sandbox group', 15, 800, 'var(--ink)')
o += box(660, 352, 200, 120, 'var(--a)', 'var(--af)', dash='6 5')
o += pills(680, 372, ['agent'], 'var(--a)')
o += pills(680, 408, ['its services'], 'var(--a)')
o += line(682, 444, 838, 444, 'var(--r)', 3, dash='6 4')
o += text(760, 462, 'one cut', 12.5, 800, 'var(--r)', 'middle', mono=True)
o += arrow(862, 412, 922, 412, 'a')
for i in range(2):
    xx = 926 + i * 110
    o += box(xx, 352, 100, 120, 'var(--a)', 'var(--af)', dash='6 5')
    o += pills(xx + 12, 372, ['agent'], 'var(--a)')
    o += pills(xx + 12, 408, ['svc'], 'var(--a)')
o += text(926, 500, 'copies still find each other', 12.5, 800, 'var(--mute)', mono=True)
o += '</svg>'
save('life', 'k7 sandbox life', 'Pause, snapshot, suspend, resume and fork in k7.', 'Pause, snapshot, suspend, fork', o)

# 3. Across nodes ----------------------------------------------------------
W, H = 1160, 610
o = f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Across nodes. Moving a sandbox, in alpha: suspend it on node A, copy its snapshot (a keyframe and at most one delta, sparse, only the chunks the target lacks) to node B, restore it there and resume it with the same memory, files and processes. Warm replicas, not available yet: k7 keeps copies of a sandbox snapshot on other nodes and refreshes a copy when its delta or its age passes a limit, so forks can start on any node that holds one; k7d does not offer this yet. Both need the same CPU vendor and family, CPU profile and VMM version, and work AMD to AMD only today.">'
o += defs(['k', 'g', 'a', 'v', 'x', 'r'])

def badge(x, y, t, c='r'):
    s, w = pill(x, y, t, f'var(--{c})', fill=f'var(--{c}f)')
    return s

def nodebox(x, y, w, h, name):
    return box(x, y, w, h, 'var(--g)', 'var(--gf)') + text(x + 18, y + 28, name, 15, 800, 'var(--g)')

o += text(20, 32, 'move a sandbox to another node', 17)
o += badge(330, 13, 'alpha', 'a')
o += nodebox(20, 50, 400, 170, 'node A')
o += pills(40, 92, ['sandbox'], 'var(--g)')
o += arrow(132, 105, 182, 105, 'x', 'suspend', 132, 146)
o += pills(186, 92, ['snapshot'], 'var(--v)')
o += text(40, 178, 'keyframe + at most one delta', 12.5, 800, 'var(--v)', mono=True)
o += nodebox(740, 50, 400, 170, 'node B')
o += pills(760, 92, ['restore'], 'var(--v)')
o += arrow(848, 105, 898, 105, 'g')
o += pills(902, 92, ['sandbox resumed'], 'var(--g)')
o += text(760, 178, 'same memory, files and processes', 12.5, 800, 'var(--g)', mono=True)
o += arrow(422, 120, 736, 120, 'v', 'copy the snapshot', 470, 108)
o += text(470, 146, 'sparse · only chunks node B lacks', 12.5, 700, 'var(--mute)', mono=True)
o += text(20, 246, 'needs k7d 0.12.0 or newer', 13, 700, 'var(--mute)', mono=True)

o += text(20, 302, 'keep warm replicas on other nodes', 17)
o += badge(356, 283, 'not available yet')
o += nodebox(20, 320, 330, 190, 'source node')
o += pills(40, 362, ['sandbox'], 'var(--g)')
o += pills(40, 398, ['snapshot'], 'var(--v)')
o += text(40, 450, 'replication:', 13, 800, 'var(--a)', mono=True)
o += text(40, 470, '  replicas, nodeSelector,', 13, 700, 'var(--ink)', mono=True)
o += text(40, 490, '  maxDeltaMiB, maxAgeSeconds', 13, 700, 'var(--ink)', mono=True)
for i, nm in enumerate(['node B', 'node C']):
    yy = 320 + i * 100
    o += nodebox(740, yy, 400, 90, nm)
    o += pills(760, yy + 44, ['replica: keyframe + delta'], 'var(--v)')
    o += path(f'M352 415 C 560 415, 560 {yy + 57}, 736 {yy + 57}', 'var(--v)', 2.5, mk='v')
o += text(400, 346, 'refreshed when the delta passes', 12.5, 700, 'var(--mute)', mono=True)
o += text(400, 364, 'maxDeltaMiB or the age maxAgeSeconds', 12.5, 700, 'var(--mute)', mono=True)
o += text(400, 500, 'forks start on any node', 12.5, 700, 'var(--mute)', mono=True)
o += text(400, 518, 'listed in availableOn', 12.5, 700, 'var(--mute)', mono=True)
o += text(20, 548, 'the API exists in k7 v1; k7d does not offer replication yet', 13, 700, 'var(--r)', mono=True)

o += pills(20, 568, ['same CPU vendor and family', 'same CPU profile', 'same VMM version', 'AMD to AMD only today'], 'var(--x)')
o += '</svg>'
save('xnode', 'k7 across nodes', 'Moving a k7 sandbox and keeping warm replicas across nodes.', 'Across nodes', o)
