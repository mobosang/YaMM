"""Create read-only source inventory. Only writes the two audit indexes."""
import ast
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from unittest.mock import patch

OUT = Path(__file__).resolve().parent
BASE = OUT.parent
sys.path.insert(0, str(BASE))
from app.store import Store

files = subprocess.check_output(
    ['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z', '--',
     'app', 'scripts', 'frontend/src', 'dataplane', 'tools/onemedia'],
    cwd=BASE).decode().split('\0')
files = sorted(f for f in files if f.endswith(('.py','.go','.tsx','.ts','.cs'))
               and not f.endswith(('_test.go','_pb2.py')) and '/static/' not in f)
db = sqlite3.connect(':memory:')
with patch('sqlite3.connect', return_value=db), patch('pathlib.Path.mkdir'):
    schema = Store(BASE)
sources = {f:(BASE / f).read_text('utf-8-sig') for f in files}
md = ['# 状态与事件索引', '',
      '配合[转移清单](转移清单.md)阅读。这里的行号是审计快照中的定义或首次写入点，不能代替跨调用的守卫。'
      ' [分支索引](分支索引.json)按文件收录条件、异步切换点、写入和入口，含源码 SHA-256。', '',
      '## 持久状态', '',
      '主库按空白内存库执行 Store 初始化与迁移后的实际字段列出。其余独立库和延迟建表按源码 DDL 提取。'
      '星号标记主键列。相同表名的多处声明合并列出。', '',
      '|表|定义位置|列|','|---|---|---|']
ddl = {}
for f,s in sources.items():
    for m in re.finditer(r'CREATE TABLE (?:IF NOT EXISTS )?(\w+)\s*\(', s, re.I):
        name = m[1]
        ddl.setdefault(name,[]).append(f + ':' + str(s.count('\n',0,m.start())+1))
        if not db.execute('SELECT 1 FROM sqlite_master WHERE type=? AND name=?', ('table',name)).fetchone():
            depth=1
            end=m.end()
            while depth:
                depth += int(s[end]=='(') - int(s[end]==')')
                end+=1
            db.execute(s[m.start():end])
for t in sorted(ddl):
    fields=', '.join(c[1]+('*' if c[5] else '') for c in db.execute('PRAGMA table_info('+t+')'))
    md.append('|§'+t+'§|'+'、'.join(ddl[t])+'|§'+fields+'§|')
db.close()
routes, all_states, index, keys = [], [], {}, {}
for f,s in sources.items():
    info = {'sha256': hashlib.sha256((BASE/f).read_bytes()).hexdigest()}
    index[f] = info
    variables = {}
    def add(name, line):
        variables.setdefault(name,line)
    def put(key, line, label):
        info.setdefault(key, []).append([line,label])
    if f.endswith('.py'):
        class Visitor(ast.NodeVisitor):
            def __init__(self):
                self.scope = []
            def scope_node(self,n):
                self.scope.append(n.name)
                put('definitions',n.lineno,'.'.join(self.scope))
                for dec in getattr(n,'decorator_list',[]):
                    if isinstance(dec,ast.Call) and isinstance(dec.func,ast.Attribute) and dec.func.attr in (
                            'get','post','put','delete','patch','websocket','api_route','options') and dec.args:
                        routes.append((f,n.lineno,dec.func.attr.upper(),ast.unparse(dec.args[0]),n.name))
                self.generic_visit(n)
                self.scope.pop()
            visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = scope_node
            def visit(self,n):
                if isinstance(n,(ast.If,ast.IfExp,ast.While,ast.Assert)):
                    put('guards',n.lineno,ast.unparse(n.test))
                elif isinstance(n,(ast.BoolOp,ast.Compare)) and not isinstance(n,ast.If):
                    put('boolean',n.lineno,ast.unparse(n))
                elif isinstance(n,ast.ExceptHandler):
                    put('exceptions',n.lineno,ast.unparse(n.type) if n.type else '*')
                elif isinstance(n,(ast.Await,ast.Yield,ast.YieldFrom,ast.AsyncWith,ast.AsyncFor)):
                    put('suspension',n.lineno,type(n).__name__)
                elif isinstance(n,ast.Call):
                    method=ast.unparse(n.func)
                    if method.endswith(('create_task','set','clear','wait','wait_for','put','get','cancel','notify','sleep','gather','add_event_handler','add_done_callback','acquire','release')):
                        put('events',n.lineno,method)
                    if method.endswith(('.get','.set')) and ('store.' in method or f=='app/store.py') and n.args and isinstance(n.args[0],ast.Constant):
                        keys.setdefault(str(n.args[0].value),set()).add(f+':'+str(n.lineno))
                    if method.endswith(('update_job','.update','.stop','.save','.start','.enqueue','.note','.set_stage')):
                        put('calls',n.lineno,method+'('+', '.join(str(k.arg)+'='+ast.unparse(k.value) for k in n.keywords if k.arg in ('state','status','cleanup_state','probe_status','paused','notice_due','trigger','review_action'))+')')
                elif isinstance(n,ast.Constant) and isinstance(n.value,str):
                    for m in re.finditer(r'\b(UPDATE|INSERT(?: OR \w+)? INTO|DELETE FROM)\s+(\w+)',n.value):
                        put('sql',n.lineno+n.value.count('\n',0,m.start()),m[0])
                elif isinstance(n,(ast.Assign,ast.AnnAssign,ast.AugAssign,ast.NamedExpr)):
                    for field in (n.targets if isinstance(n,ast.Assign) else [n.target]):
                        key=ast.unparse(field)
                        put('assign',n.lineno,key)
                        if (not self.scope or key.startswith(('self.','app.state.')) or
                                (len(self.scope)==1 and isinstance(n,ast.AnnAssign))):
                            name = (self.scope[0]+'.' if self.scope and key.startswith('self.') else
                                    self.scope[0]+'.' if self.scope and isinstance(n,ast.AnnAssign) else '') + key.removeprefix('self.')
                            add(name,n.lineno)
                super().visit(n)
        Visitor().visit(ast.parse(s))
    else:
        struct = None
        for i,line in enumerate(s.splitlines(),1):
            stripped = line.strip()
            if stripped.startswith(('//','*','/*')):
                continue
            if re.search(r'\b(if|for|while|select|case|switch|catch|when|guard)\b|&&|\|\||\?\s',line):
                put('guards',i,stripped)
            if re.search(r'\b(await|go|defer|lock|async|useEffect|setInterval|setTimeout|on[A-Z]\w+|Task|WaitAsync)\b|\.Lock\(|<-|\.HandleFunc\(',line):
                put('events',i,stripped)
            if re.search(r'\bfunc\b|\bfunction\b|(?:public|private|internal) .*\(',line):
                put('definitions',i,stripped)
            if re.search(r'(?<![=!<>])=(?!=|>)|\+\+|--|\.Store\(|\.Add\(|set[A-Z]\w*\(',line):
                put('assign',i,stripped)
            if f.endswith('.go'):
                if m:=re.match(r'type (\w+) struct \{',line):
                    struct = m[1]
                elif line.startswith('}'):
                    struct=None
                elif struct and (m:=re.match(r'\s+([\w, ]+?)\s+[\w*\[]',line)):
                    add(struct+'.'+m[1],i)
                if m:=re.search(r'mux.HandleFunc\("([^"]+)"',line):
                    verb,_,path=m[1].rpartition(' ')
                    routes.append((f,i,verb or '*',path,'HandleFunc'))
            elif f.endswith('.cs'):
                if re.search(r'\b(private|public|internal|protected)\b',line) and '(' not in line:
                    add(stripped.split('=')[0].strip(),i)
            elif (m:=re.search(r'\b(?:const|let)\s+(\[[^]]+\]|\w+)\s*=\s*(?:React\.)?use(?:State|Ref|Reducer|Memo|Callback|SyncExternalStore)\b',line)):
                add(m[1],i)
    if variables:
        info['fields']=variables
        all_states.extend(['### '+f, '', ' · '.join('§'+k+'§ L'+str(v) for k,v in variables.items()),''])
md+=['','## 设置键','','列出直接访问 store 的字符串键。动态 JSON、临时变量及闭包见分支索引。','']
for key,hits in sorted(keys.items()):
    md.append('- §'+key+'§ '+', '.join(sorted(hits)))
md+=['','## HTTP 入口','','|入口|方法或回调|位置|','|---|---|---|']
for f,i,verb,path,name in routes:
    md.append(f'|§{verb} {path}§|{name}|{f}:{i}|')
md+=['','## 内存及配置','','Python 按模块、数据类与实例赋值提取，前端按 Hook，Go 按结构体，C# 按字段声明提取。'
     '其余局部状态可按分支索引的 assign 和 guards 查找。正则只作导航，可能同时列出派生值、漏掉多行声明或动态绑定。','']+all_states
(OUT/'状态索引.md').write_text('\n'.join(md).replace('§',chr(96))+'\n','utf-8')
with (OUT/'分支索引.json').open('w',encoding='utf-8') as out:
    out.write('{\n'+',\n'.join(json.dumps(f)+': {\n'+',\n'.join(json.dumps(k)+': '+(
        '[\n'+',\n'.join(json.dumps(x,ensure_ascii=False) for x in v)+'\n]' if isinstance(v,list) else json.dumps(v,ensure_ascii=False)) for k,v in info.items())+'\n}' for f,info in index.items())+'\n}\n')
print(len(files),'files',len(ddl),'tables',len(routes),'routes',len(keys),'keys')
print({k:sum(len(i.get(k,())) for i in index.values()) for k in ('fields','assign','guards','boolean','suspension','events','sql')})
