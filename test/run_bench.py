#!/usr/bin/env python3
"""Linux 回环 A/B 压测。用新进程和动态端口隔离各轮，保留每轮结果和构建信息。"""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import select
import statistics
import subprocess as sp
import time

ROOT = Path(__file__).resolve().parents[1]
HZ = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")
KEYS = ['mode', 'clients', 'slots', 'workers']


def ticks(base):
    fields = (base/'stat').read_text().rsplit(')', 1)[1].split()
    return int(fields[11]) + int(fields[12])  # utime + stime


def sample(pid):
    base = Path('/proc')/str(pid)
    rss = int((base/'statm').read_text().split()[1]) * PAGE / 1048576
    return ticks(base), rss, len(os.listdir(base/'fd'))


def line(proc, seconds):
    # stdout 采用无缓冲二进制读取，避免 select 漏掉 Python 已经预读的行。
    if not select.select([proc.stdout], [], [], seconds)[0]:
        raise TimeoutError(f'process {proc.pid} timed out')
    data = proc.stdout.readline().decode().strip()
    if not data:
        raise RuntimeError(f'process {proc.pid} stopped early')
    return data


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait()


def run(build, seconds, cfg, log):
    mode, clients, slots, workers = cfg
    options = dict(stdout=sp.PIPE, stderr=log, bufsize=0)
    server = sp.Popen([build/'user_server', '0', str(workers)], **options)
    try:
        while True:
            startup = line(server, 5)
            if startup.startswith('Listening on '):
                port = startup.rsplit(':', 1)[-1]
                break
        args = [build/'bench_ab', mode, port, str(clients), str(seconds), str(slots)]
        client = sp.Popen(args, **options)
        try:
            if line(client, 30) != 'BEGIN':
                raise RuntimeError('missing BEGIN')
            main = Path('/proc')/str(server.pid)/'task'/str(server.pid)
            samples = []
            # 在 BEGIN 和 END 之间每 25ms 采样。按首尾采样间的实际时间计算 CPU。
            while True:
                try:
                    samples.append((time.monotonic(), sample(client.pid), sample(server.pid), ticks(main)))
                except (FileNotFoundError, ProcessLookupError):
                    break
                if select.select([client.stdout], [], [], 0.025)[0]:
                    break
                if samples[-1][0]-samples[0][0] > seconds+6:
                    raise TimeoutError('missing END')
            if line(client, 3) != 'END':
                raise RuntimeError('missing END')
            row = dict(item.split('=', 1) for item in line(client, 5).split())
            if client.wait(timeout=3) not in (0,1):
                raise RuntimeError('client failed')
            data = dict(zip(KEYS, cfg))
            for key, val in row.items():
                data[key] = int(val) if key in ('ok','failed','timeout') else float(val)
            total = sum(data[k] for k in ('ok','failed','timeout'))
            if not total or len(samples)<2:
                raise RuntimeError('too few samples')
            data.update(port=port, total=total, success_pct=100*data['ok']/total,
                        timeout_pct=100*data['timeout']/total, samples=len(samples))
            elapsed = samples[-1][0]-samples[0][0]
            factor = 100/HZ/elapsed
            for i, name in enumerate(('client','server'),1):
                data[name+'_cpu_pct'] = round((samples[-1][i][0]-samples[0][i][0])*factor,2)
                data[name+'_rss_mib'] = round(max(s[i][1] for s in samples),2)
                data[name+'_fd'] = max(s[i][2] for s in samples)
            data['io_cpu_pct'] = round((samples[-1][3]-samples[0][3])*factor,2)
            return data
        finally:
            stop(client)
    finally:
        stop(server)


def git_info(*args):
    # 源码快照可以脱离 Git 工作区单独运行。
    if not (ROOT/'.git').exists():
        return 'source archive'
    try:
        return sp.check_output(['git', *args], cwd=ROOT, text=True, stderr=sp.DEVNULL).rstrip()
    except (OSError, sp.CalledProcessError):
        return 'unavailable'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build', type=Path, default=ROOT/'build-release')
    parser.add_argument('--seconds', type=int, default=2, choices=range(1,31))
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--suite', choices=['ab','full','workers','slots'], default='full')
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error('rounds must be positive')
    build = args.build.resolve()
    out = args.out or build/'bench-results'/time.strftime('level22-%Y%m%d-%H%M%S')
    out.mkdir(parents=True, exist_ok=False)
    print('results:', out, flush=True)
    meta = dict(date=time.strftime('%FT%T%z'), host=platform.release(), cpus=os.cpu_count(),
                git=git_info('rev-parse','HEAD'),
                changes=git_info('status','--short'),
                binaries={p:hashlib.sha256((build/p).read_bytes()).hexdigest() for p in ('bench_ab','user_server')},
                seconds=args.seconds, rounds=args.rounds, suite=args.suite, warmup_per_thread=100,
                config=(build/'CMakeFiles/bench_ab.dir/flags.make').read_text() if (build/'CMakeFiles/bench_ab.dir/flags.make').exists() else 'see CMakeCache.txt')
    (out/'meta.json').write_text(json.dumps(meta, indent=2, ensure_ascii=False))
    rows = []
    with (out/'runs.csv').open('w') as f, (out/'errors.log').open('w') as log:
        for n in range(1,args.rounds+1):
            # 对照组紧邻运行，奇偶轮切换先后顺序，其他组的顺序按固定种子打乱。
            groups = []
            if args.suite in ('ab','full'):
                for c in (1,4):
                    groups.append([(m,c,4,4) for m in ('short','pool')])
            if args.suite=='full':
                groups.extend([[('pool',c,4,4)] for c in (8,32,64)])
            if args.suite in ('full','slots'):
                groups.append([('pool',16,s,4) for s in (4,16)])
            if args.suite in ('full','workers'):
                ws = (1,2,8,16) if args.suite=='full' else (1,2,4,8,16)
                groups.extend([[('pool',4,4,w)] for w in ws])
            random.Random(2200+n).shuffle(groups)
            for group in groups:
                for cfg in group[::1 if n%2 else -1]:
                    print(n, cfg, file=log, flush=True)
                    row = dict(round=n, **run(build,args.seconds,cfg,log))
                    if not rows:
                        fields = list(row)
                        for key in ('avg_us','p50_us','p95_us','p99_us','lease_us','lease_pct','slow1_lease_pct'):
                            if key not in fields:
                                fields.append(key)
                        writer = csv.DictWriter(f,fieldnames=fields)
                        writer.writeheader()
                    writer.writerow(row)
                    f.flush()
                    rows.append(row)
                    print(n, *cfg, round(row['qps']), 'QPS', 'errors', row['total']-row['ok'], flush=True)
    with (out/'medians.csv').open('w') as f:
        writer = csv.DictWriter(f,fieldnames=KEYS+['runs']+[k for k in fields if k not in KEYS+['round','port']])
        writer.writeheader()
        for key in sorted({tuple(r[k] for k in KEYS) for r in rows}):
            group = [r for r in rows if tuple(r[k] for k in KEYS)==key]
            summary = dict(zip(KEYS,key),runs=len(group))
            for field in writer.fieldnames[len(KEYS)+1:]:
                if all(field in r for r in group):
                    summary[field] = round(statistics.median(r[field] for r in group),3)
            writer.writerow(summary)
    if any(r['ok']!=r['total'] for r in rows):
        raise SystemExit('failures recorded, inspect runs.csv and errors.log')


if __name__=='__main__':
    main()
