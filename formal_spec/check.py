"""Finite guarded actions -> TLA+ plus a small independent-of-TLC graph walk.

Run python -B formal_spec/check.py to check the on-disk specifications and replay.
Pass --write to regenerate the .tla, .cfg and trace catalogue from scenarios.py.
No imports from YaMM. Only conjunctions of equalities, constant assignments,
negated bad-state predicates and single leads-to obligations are supported.
"""
from collections import deque
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent
models = []


def fields(expr):
    pairs = [word.split("=") for word in expr.split()]
    assert all(len(p) == 2 and all(re.fullmatch("[a-zA-Z][a-zA-Z0-9]*", v) for v in p) for p in pairs)
    assert len(dict(pairs)) == len(pairs)
    return dict(pairs)


def guard(cond, prime=""):
    return " /\\ ".join(f'{k}{prime} = "{v}"' for k, v in cond.items()) or "TRUE"


class Model:
    def __init__(self, name, initial, *ends):
        self.name = name
        self.init = fields(initial)
        self.ends = [fields(x) for x in ends]
        self.rules, self.invariants, self.live = [], {}, {}
        self.reserved = {}
        self.fair_action = None
        models.append(self)

    def step(self, name, when, then):
        self.rules.append((name, fields(when), fields(then)))

    def forbid(self, name, condition):
        self.invariants[name] = fields(condition)

    def progress(self, name, cause, goal):
        self.live[name] = fields(cause), fields(goal)

    def retain(self, values):
        """Keep prohibited values in TypeOK when their last producer was removed."""
        self.reserved.update(fields(values))

    def spec(self):
        domain = {k: {v} for k, v in self.init.items()}
        for k, v in self.reserved.items():
            domain[k].add(v)
        for _, _, post in self.rules:
            for k, v in post.items():
                domain[k].add(v)
        for check in (self.ends + [c for _, c, _ in self.rules] + list(self.invariants.values())
                      + [c for pair in self.live.values() for c in pair]):
            assert all(v in domain[k] for k, v in check.items()), (self.name, check)
        names = ", ".join(domain)
        text = [f"---- MODULE {self.name} ----", r"\* Generated from scenarios.py. Scenario boundaries are in the audit.",
                "VARIABLES " + names, "vars == <<" + names + ">>", "", "TypeOK =="]
        for k, values in domain.items():
            text.append("    /\\ " + k + " \\in {" + ", ".join(f'"{x}"' for x in sorted(values)) + "}")
        text += ["", "Init == " + guard(self.init), ""]
        actions = []
        for name, pre, post in self.rules + [(f"Rest{i}", c, {}) for i, c in enumerate(self.ends)]:
            assert name not in actions
            actions.append(name)
            text += [name + " ==", "    /\\ " + guard(pre)]
            if post:
                text.append("    /\\ " + guard(post, "'"))
            unchanged = ", ".join(k for k in domain if k not in post)
            if unchanged:
                text.append("    /\\ UNCHANGED <<" + unchanged + ">>")
            text.append("")
        fairness = r"WF_vars(Next)"
        if self.fair_action:
            assert self.fair_action in actions
            fairness += r" /\ WF_vars(" + self.fair_action + ")"
        text += ["Next ==", *["    \\/ " + name for name in actions], "",
                 r"Spec == Init /\ [][Next]_vars /\ " + fairness, ""]
        for name, bad in self.invariants.items():
            text.append(name + " == ~(" + guard(bad) + ")")
        for name, (cause, goal) in self.live.items():
            text.append(name + " == (" + guard(cause) + ") ~> (" + guard(goal) + ")")
        cfg = ["SPECIFICATION Spec", "INVARIANT TypeOK"]
        cfg += ["INVARIANT " + k for k in self.invariants] + ["PROPERTY " + k for k in self.live]
        return "\n".join(text + ["====", ""]), "\n".join(cfg) + "\n"

    def graph(self):
        start = tuple(self.init.values())
        paths, edges, used = {start: ()}, {}, set()
        work = deque([start])
        while work:
            s = work.popleft()
            edges[s] = []
            for name, pre, post in self.rules:
                if not self.matches(s, pre):
                    continue
                t = tuple((dict(zip(self.init, s)) | post).values())
                assert t != s, (self.name, name)
                used.add(name)
                edges[s].append((name, t))
                if t not in paths:
                    paths[t] = paths[s] + (name,)
                    work.append(t)
            if any(self.matches(s, c) for c in self.ends):
                assert not edges[s], (self.name, s, "rest masks work")
                edges[s].append(("Rest", s))
        unused = {name for name, *_ in self.rules} - used
        assert not unused, (self.name, unused)
        return paths, edges

    def matches(self, state, cond):
        return cond.items() <= dict(zip(self.init, state)).items()

    def lasso(self, paths, edges, cause, goal):
        # A violation of P ~> Q needs a reachable P with a fair infinite suffix
        # avoiding Q. Under WF(Next), a changing cycle or stable resting/dead
        # state suffices. BFS gives the shortest prefix and shortest closing loop.
        hits = []
        assert any(self.matches(s, cause) for s in paths), self.name
        for start in paths:
            if not self.matches(start, cause) or self.matches(start, goal):
                continue
            tail = self.walk(start, edges, goal)
            for root, prefix in tail.items():
                for name, nxt in edges[root] or [("Stutter", root)]:
                    # For one additional weak fairness obligation, a fair cycle
                    # can be rotated to start at a disabled state or that action.
                    if (self.fair_action and name != self.fair_action and
                            any(label == self.fair_action for label, _ in edges[root])):
                        continue
                    if nxt not in tail:
                        continue
                    cycle = self.walk(nxt, edges, goal).get(root)
                    if cycle is not None:
                        hits.append((paths[start] + prefix, (name,) + cycle, root))
        return min(hits, key=lambda x: len(x[0]) + len(x[1]), default=None)

    def walk(self, root, edges, goal):
        work, via = deque([root]), {root: ()}
        while work:
            s = work.popleft()
            for name, t in edges[s]:
                if t not in via and not self.matches(t, goal):
                    via[t] = via[s] + (name,)
                    work.append(t)
        return via

    def check(self):
        paths, edges = self.graph()
        dead = [s for s in edges if not edges[s]]
        count = sum(map(len, edges.values()))
        header = f"## [{self.name}]({self.name}.tla) · [配置]({self.name}.cfg)"
        rows = [header, "", f"{len(paths)} 个可达状态，{count} 条边，{len(dead)} 个无后继状态。", "",
                "初态 `" + guard(self.init) + "`", "", "|性质|事件序列，括号内为无限循环|首个坏状态或循环入口|",
                "|---|---|---|"]
        def row(name, path, state, loop=()):
            if state is None:
                rows.append(f"|{name}|界内未见反例|—|")
                return
            seq = " → ".join(path) or "Init"
            if loop:
                seq += " → (" + " → ".join(loop) + ")ω"
            rows.append(f"|{name}|{seq}|`" + guard(dict(zip(self.init, state))) + "`|")
        for s in dead:
            row("Deadlock", paths[s], s)
        for name, bad in self.invariants.items():
            state = next((s for s in paths if self.matches(s, bad)), None)
            row(name, paths.get(state), state)
        for name, (cause, goal) in self.live.items():
            hit = self.lasso(paths, edges, cause, goal)
            row(name, hit[0], hit[2], hit[1]) if hit else row(name, (), None)
        return (len(paths), count, len(dead)), "\n".join(rows)


def emit(file, content):
    path = ROOT / file
    if "--write" in sys.argv and (not path.exists() or path.read_text(encoding="utf-8") != content):
        path.write_text(content, encoding="utf-8")
    else:
        assert path.read_text(encoding="utf-8") == content, f"out of sync {path}"


if __name__ == "__main__":
    from scenarios import define
    define(Model)
    assert len({m.name for m in models}) == len(models)
    totals, details = [0, 0, 0], []
    for model in models:
        tla, cfg = model.spec()
        counts, section = model.check()
        emit(model.name + ".tla", tla)
        emit(model.name + ".cfg", cfg)
        totals = [a+b for a, b in zip(totals, counts)]
        details.append(section)
    result = f"共 {len(models)} 个独立模型，合计 {totals[0]} 个可达状态、{totals[1]} 条边、{totals[2]} 个无后继状态。"
    print(result)
    intro = ["# 有限状态枚举结果", result,
             "本表由 Python 枚举，独立执行的 TLC 结果见[修复复验](修复复验.md)。计数按模型分别相加，包含显式终点 Rest 自环。"
             "每条路径从该模型 Init 出发，按抽象事件数取最短。活性采用 WF(Next)，SM06 另要求独立轮询器弱公平。循环前缀与周期合并计长。"
             "Rest 代表当前模型中的静止状态。无后继单独统计，业务停滞可能表现为无限轮询或静止。"
             "脚本退出成功表示生成物一致、动作均可达，不代表性质全部成立。"]
    emit("枚举结果.md", "\n\n".join(intro + details) + "\n")
