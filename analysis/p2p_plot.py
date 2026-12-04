"""Plot of the workstream B dissemination sweep (design log DL-088).

Reads the `runs.jsonl` that `rm-peer-bench sweep` writes and draws two
panels: delivery ratio against the peer copies sent per update, for every
gossip setting and the direct baseline; and the copies the origin itself
sends per update, with the duplicate rate.

    python analysis/p2p_plot.py results/summary/p2p/runs.jsonl results/summary/p2p/p2p-tradeoff.png
"""
import collections
import json
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def main(src, dst):
    runs = [json.loads(line) for line in open(src)]
    agg=collections.defaultdict(list)
    for r in runs: agg[r['config']].append(r)
    def m(c,k): return sum(x[k] for x in agg[c])/len(agg[c])
    fig,axes=plt.subplots(1,2,figsize=(11,4.2))
    groups=[("n24","8 processes per zone","#2a6f97"),("n48","16 processes per zone","#c8553d"),("n64-z1","64 processes per zone","#3a7d44")]
    ax=axes[0]
    for pre,label,col in groups:
        cs=[c for c in agg if c.startswith(pre+"-") and "offline" not in c]
        if pre!="n64-z1": cs=[c for c in cs if not c.startswith("n64")]
        g=[c for c in cs if "gossip" in c]; d=[c for c in cs if "direct" in c]
        ax.scatter([m(c,'sends_per_update') for c in g],[m(c,'delivery_ratio') for c in g],color=col,marker='o',label=f"gossip, {label}")
        for c in g:
            off=(3,6) if c.endswith('f8-h2') else (3,-9)
            ax.annotate(c.split('gossip-')[1],(m(c,'sends_per_update'),m(c,'delivery_ratio')),fontsize=7,xytext=off,textcoords='offset points',color=col,ha='right' if c.endswith('f8-h2') else 'left')
        ax.scatter([m(c,'sends_per_update') for c in d],[m(c,'delivery_ratio') for c in d],color=col,marker='s',s=60,edgecolor='black',label=f"direct, {label}")
    ax.set_xlabel("Peer copies sent per update (all processes)")
    ax.set_ylabel("Delivery ratio")
    ax.set_title("Coverage against forwarding cost")
    ax.grid(alpha=.3); ax.legend(fontsize=7,loc='lower right')
    ax=axes[1]
    labels=[];orig=[];dup=[]
    for c in ["n24-direct","n24-gossip-f3-h3","n48-direct","n48-gossip-f3-h3","n64-z1-direct","n64-z1-gossip-f3-h3"]:
        labels.append(c.replace("-gossip","\ngossip").replace("-direct","\ndirect").replace("n64-z1","n64")); orig.append(m(c,'origin_sends_per_update')); dup.append(m(c,'duplicate_rate'))
    x=range(len(labels))
    b=ax.bar(x,orig,color=["#888" if "direct" in l else "#2a6f97" for l in labels])
    ax.set_xticks(list(x)); ax.set_xticklabels(labels,fontsize=8)
    ax.set_ylabel("Copies the origin sends per update")
    ax.set_title("Origin cost per update: direct grows with the zone")
    for i,(o,dd) in enumerate(zip(orig,dup)):
        ax.text(i,o+1,f"{o:.0f}\ndup {dd:.2f}",ha='center',fontsize=7)
    ax.grid(axis='y',alpha=.3); ax.set_ylim(0,75)
    fig.tight_layout()
    fig.savefig(dst, dpi=160)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
