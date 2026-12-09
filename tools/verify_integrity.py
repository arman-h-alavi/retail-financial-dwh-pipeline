#!/usr/bin/env python3
"""Check the provided dataset against its SHA-256 manifest (Python 3.10+)."""
import argparse, hashlib, json, logging
from pathlib import Path

def main() -> None:
    """Verify every manifest entry and fail with nonzero status on mismatch."""
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory',type=Path); args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format='%(levelname)s %(message)s')
    try:
        manifest=json.loads((args.directory/'MANIFEST.json').read_text(encoding='utf-8'))
        for name,expected in manifest['sha256'].items():
            if Path(name).name!=name: raise ValueError(f'Unsafe manifest name: {name}')
            h=hashlib.sha256()
            with (args.directory/name).open('rb') as f:
                for chunk in iter(lambda:f.read(1<<20),b''):h.update(chunk)
            if h.hexdigest()!=expected:raise ValueError(f'Checksum mismatch: {name}')
            logging.info('PASS %s',name)
        logging.info('All files verified; manifest stats: %s',manifest['stats'])
    except (OSError,ValueError,KeyError) as e:
        logging.error('%s',e);raise SystemExit(1) from e
if __name__=='__main__':main()
