import re,sys
for f in sys.argv[1:]:
    t=open(f"/tmp/ci/{f}.txt").read()
    b=re.split(r"\n(?=#\d+ )",t)
    for x in b[1:]:
        L=x.split("\n"); print(f,L[0], "|", [l[:420] for l in L if l.startswith("   FIRST")or l.startswith("   ours  V") or l.startswith("   ours  L")])
    print(L[-2] if t.endswith("\n") else L[-1])
