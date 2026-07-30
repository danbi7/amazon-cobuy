import argparse, csv, os, re, sys
from typing import Optional

ASIN_RE = re.compile(r'^ASIN:\s*(\S+)')
GROUP_RE = re.compile(r'^\s*group\s*:\s*(.+)', re.IGNORECASE)
CAT_HDR_RE = re.compile(r'^\s*categories\s*:\s*\d+', re.IGNORECASE)
CAT_SEG_RE = re.compile(r'\|([^|\[\]]+)\[\d+\]') 

def top2_from_cat(line: str) -> Optional[str]:
    line = line.strip()
    segs = CAT_SEG_RE.findall(line)
    if not segs:
        return None
    segs = [s.strip() for s in segs if s.strip()]
    return ">".join(segs[:2]) if segs else None

def normalize_group(g: Optional[str], cat_top2: Optional[str]) -> Optional[str]:
    if g:
        g = g.strip()
    if not g and cat_top2:
        g = cat_top2.split(">")[0].strip()
    if not g:
        return None
    gl = g.lower()
    if gl.startswith("book"):   return "Book"
    if gl.startswith("dvd"):    return "DVD"
    if gl.startswith("music"):  return "Music"
    if gl.startswith("video"):  return "Video"
    return g

def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in",  dest="in_path",  required=True)
    ap.add_argument("--out", dest="out_path", required=True)
    ap.add_argument("--groups", type=str, default="", help='e.g., "Book,DVD"')
    args = ap.parse_args()

    keep = {g.strip() for g in args.groups.split(",") if g.strip()}
    use_keep = len(keep) > 0

    os.makedirs(os.path.dirname(os.path.abspath(args.out_path)), exist_ok=True)
    out = open(args.out_path, "w", newline="", encoding="utf-8")
    w = csv.writer(out)
    w.writerow(["asin","group","cat_top2","cat_paths_count"])

    asin: Optional[str] = None
    group: Optional[str] = None
    in_cats = False
    cat_top2: Optional[str] = None
    paths = 0

    def flush() -> None:
        nonlocal asin, group, in_cats, cat_top2, paths
        if asin:
            gnorm = normalize_group(group, cat_top2)
            if (not use_keep) or (gnorm in keep):
                w.writerow([asin, gnorm or "", cat_top2 or "", paths])
        asin = group = cat_top2 = None
        in_cats = False
        paths = 0

    line_no = 0
    with open(args.in_path, "r", encoding="latin-1", errors="ignore") as f:
        for raw in f:
            line_no += 1
            if (line_no % 200000) == 0:
                print(f"[parse] {line_no:,} lines", file=sys.stderr)
            line = raw.rstrip("\n")
            s = line.lstrip() 
            m = ASIN_RE.match(line)
            if m:
                if asin is not None:
                    flush()
                asin = m.group(1)
                in_cats = False
                continue

            if line.startswith("Id:"):
                flush()
                in_cats = False
                continue

            m = GROUP_RE.match(line)
            if m:
                group = m.group(1).strip()
                continue

            if CAT_HDR_RE.match(line):
                in_cats = True
                continue

            if in_cats or s.startswith("|"):
                if s.startswith("|"):
                    paths += 1
                    if cat_top2 is None:
                        t2 = top2_from_cat(s)
                        if t2:
                            cat_top2 = t2
                    continue
                else:
                    in_cats = False

    flush()
    out.close()

if __name__ == "__main__":
    main()
