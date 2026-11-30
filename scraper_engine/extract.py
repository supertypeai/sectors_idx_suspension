"""Announcement extraction: dates, reasons, mass tables, unsuspension routing.

Every announcement ends in exactly one verdict, so a PDF that yields nothing is
visible instead of silently absent from idx_suspension.

Verdicts:
    OK_START        row(s) with a real halt date and a regulatory reason
                    (a tabular general-feed notice also lands here, detail 'table')
    OK_CONTINUATION mass-list rows whose status is not "Active"
    UNSUSPENSION    first decision clause opens a suspension, it does not impose one
    NO_DATE         no date inside the decision block
    NO_REASON       no regulatory cause in the document
    NON_EQUITY      ticker is not a listed company (ETF, reksa dana, DINFRA)
    PARSE_FAILED    unexpected document shape

Dates are never invented: when the decision block cannot be read, the row is
quarantined rather than dated from the announcement header.
"""
import re
from datetime import date

from dataclasses import dataclass, field
from typing import Callable

# ---------------------------------------------------------------- vocabulary
MONTHS = {}
for _num, _names in enumerate([
        ('januari', 'january', 'jan'), ('februari', 'february', 'feb'),
        ('maret', 'march', 'mar'), ('april', 'apr'), ('mei', 'may'),
        ('juni', 'june', 'jun'), ('juli', 'july', 'jul'),
        ('agustus', 'august', 'aug', 'agu', 'agt'),
        ('september', 'sep', 'sept'), ('oktober', 'october', 'okt', 'oct'),
        ('november', 'nov'), ('desember', 'december', 'des', 'dec')], 1):
    for _name in _names:
        MONTHS[_name] = _num

# "memandang perlu untuk" is how the cooling-down notices word the same decision
DECISION = r'(?:memutuskan\s+untuk|memandang\s+perlu\s+untuk|decided\s+to)'
ANCHOR = (r'(?:terhitung\s+sejak|efektif\s+(?:mulai|pada)|mulai\s+sesi|sejak\s+sesi'
          r'|pada\s+tanggal|effective\s+from)')
ID_DATE = r'(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})'
EN_DATE = r'([A-Za-z]+)\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})'
# Sesi I / opening auctions start the day, so only Sesi II and later means a
# halt that begins after the stock already traded. "Periodic Call Auction" alone
# is a trading venue, not a late session (2026-07-01 lists say "Session I of the
# Periodic Call Auction").
MID_SESSION = (r'sesi\s+(?:ii|iii|iv|2|3|4)\b'
               r'|session\s+(?:ii|iii|iv|2|3|4)\b')

# family -> canonical reason text stored in idx_suspension.reason.
#
# Families in use: price-increase, price-decrease, investor-protection, bond-coupon-delay,
# sukuk-delay, coupon-funding, lk-sanction, lk-interim, lk-audited, listing-fee, delisting,
# delisting-request, going-concern, special-monitoring, board-suspension, and 'table' for a
# halt read out of a tabular general-feed notice (the cause is that table's
# "Penyebab Suspensi" cell, not a mapped phrase).
# Families that describe a board placement rather than an event-driven halt. A
# multi-company negative-equity / Special Monitoring list is not a discrete trading
# suspension for this table: the badge belongs to the board status. Single-company
# announcements that cite the same wording stay valid halts.
BOARD_STATUS_FAMILIES = {'special-monitoring'}
# The decision clause itself, before the ticker list: a board list that suspends trading
# here is a halt (2025-01-31, 2025-04-30, 2025-08-01 all place names on the special
# monitoring board AND suspend them), while a placement notice never says it suspends.
# `pengh?entian` also matches IDX's occasional misspelling ("pengetian sementara").
DECISION_SUSPENDS = re.compile(r'melakukan suspensi|pengh?entian sementara|suspend\w*', re.I)

REASONS: list[tuple[str, str, str]] = [
    ('peningkatan harga kumulatif yang signifikan',
     'price-increase', 'Terjadinya peningkatan harga kumulatif yang signifikan pada saham {symbol}'),
    ('penurunan harga kumulatif yang signifikan',
     'price-decrease', 'Terjadinya penurunan harga kumulatif yang signifikan pada saham {symbol}'),
    ('sebagai bentuk perlindungan bagi investor',
     'investor-protection', 'Dalam rangka cooling down sebagai bentuk perlindungan bagi investor'),
    ('penundaan pembayaran bunga obligasi',
     'bond-coupon-delay', 'Perseroan menunda pembayaran bunga obligasi'),
    ('penundaan pembayaran bunga sukuk',
     'sukuk-delay', 'Perseroan menunda pembayaran bunga sukuk mudharabah'),
    ('kesiapan dana pembayaran bunga',
     'coupon-funding', 'Perseroan belum menyiapkan dana pembayaran bunga obligasi/sukuk'),
    ('sanksi atas penyampaian laporan keuangan',
     'lk-sanction', 'Sanksi atas penyampaian laporan keuangan'),
    ('laporan keuangan interim',
     'lk-interim', 'Belum menyampaikan laporan keuangan interim'),
    ('laporan keuangan auditan',
     'lk-audited', 'Belum menyampaikan laporan keuangan auditan tahunan'),
    ('annual audited financial statements',
     'lk-audited', 'Belum menyampaikan laporan keuangan auditan tahunan'),
    ('audited financial statements',
     'lk-audited', 'Belum menyampaikan laporan keuangan auditan tahunan'),
    ('interim financial statements',
     'lk-interim', 'Belum menyampaikan laporan keuangan interim'),
    # 2026-02-18: annual listing fee sanction. The old phrase carried the year, so a
    # 50-ticker notice matched nothing and was dropped as NO_REASON.
    ('biaya pencatatan tahunan',
     'listing-fee', 'Keterlambatan pembayaran biaya pencatatan tahunan (annual listing fee)'),
    ('voluntary delisting',
     'delisting', 'Perseroan berencana melakukan voluntary delisting dan go private'),
    ('pembatalan pencatatan',
     'delisting-request', 'Permohonan pembatalan pencatatan (delisting) saham Perseroan'),
    # 2026-07-01: trading was halted for companies still trading while on the special
    # monitoring board, so the notice is a suspension, not a board placement.
    ('with active trading status',
     'board-suspension', 'Suspensi perdagangan Efek bagi Perusahaan Tercatat dengan status '
                         'perdagangan aktif di Papan Pemantauan Khusus'),
    ('papan pemantauan khusus',
     'special-monitoring', 'Efek Perseroan telah berada dalam papan pemantauan khusus'),
    ('special monitoring board',
     'special-monitoring', 'Efek Perseroan telah berada dalam papan pemantauan khusus'),
    ('ketidakpastian atas kelangsungan usaha',
     'going-concern', 'Sehubungan dengan adanya ketidakpastian atas kelangsungan usaha'),
]


@dataclass
class Row:
    symbol: str
    suspension_date: str | None   # None only for a row kept for the ledger, never inserted
    reason: str | None
    reason_family: str | None
    evidence: str | None
    raw_date: str | None = None   # date stated by IDX before any L3 shift


@dataclass
class Extraction:
    verdict: str
    rows: list[Row] = field(default_factory=list)
    evidence: str | None = None
    detail: str | None = None


def _flat(text: str) -> str:
    return ' '.join(text.split())


def decision_block(text: str) -> str:
    """Text from the decision clause onwards, bounded so footers cannot win."""
    flat = _flat(text)
    m = re.search(DECISION, flat, re.I)
    if not m:
        return ''
    return flat[m.start():m.start() + 1500]


def _day(iso: str):
    return date.fromisoformat(iso)

def _iso(year: str, month: str, day: str) -> str | None:
    number = MONTHS.get(month.lower())
    if not number:
        return None
    return f'{int(year):04d}-{number:02d}-{int(day):02d}'


def parse_effective_date(text: str, announced: str | None = None,
                         next_session: Callable[[str], str] | None = None
                         ) -> tuple[str | None, str | None, str]:
    """Date the halt starts, read only from the decision block.

    A halt announced "sejak Sesi II/IV ..." on the announcement day itself only
    begins after earlier sessions traded, so it is normalised to the next trading
    session (weekends and holidays skipped by the caller's calendar). Without a
    calendar the raw date is returned and the caller decides.

    Returns (iso_date | None, evidence | None, kind) with kind in
    direct | mid_session | unresolved.
    """
    block = decision_block(text)
    if not block:
        return None, None, 'no_decision'
    for pattern, order in ((ID_DATE, 'dmy'), (EN_DATE, 'mdy')):
        m = re.search(ANCHOR + r'.{0,200}?' + pattern, block, re.I)
        if not m:
            continue
        if order == 'dmy':
            date = _iso(m.group(3), m.group(2), m.group(1))
        else:
            date = _iso(m.group(3), m.group(1), m.group(2))
        if not date:
            continue
        evidence = block[m.start():m.start() + 140]
        mid = re.search(MID_SESSION, evidence, re.I)
        if mid and announced and date == announced:
            if next_session is None:
                return date, evidence, 'unresolved'
            return next_session(date), evidence, 'mid_session'
        return date, evidence, 'direct'
    return None, None, 'no_date'


TABLE_DATE_ID = re.compile(r'(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})')
TABLE_DATE_NUM = re.compile(r'(\d{1,2})-(\d{2})-(\d{4})')
TABLE_WINDOW = 45          # cells read after the ticker row until the date shows up
TABLE_SKIP_CELL = re.compile(r'(?i)^(sesi|session|seluruh|all markets|pasar|regular)')


# The general announcement feed mixes three kinds of document under a suspension title.
GENERAL_IMPOSE = re.compile(r'penghentian sementara perdagangan|temporary (trading )?suspension'
                            r'|suspensi (perdagangan|efek)', re.I)
GENERAL_RELIEF = re.compile(r'^\s*(pembukaan|pencabutan|lifting|opening)|hanya di pasar negosiasi',
                            re.I)
GENERAL_NOISE = re.compile(r'rencana|realisasi|keterbukaan|laporan|perkembangan|pemulihan'
                           r'|penyesuaian|perpanjangan|permohonan|progress|pemberitahuan', re.I)


def general_imposition(title: str) -> bool:
    """True for a general-feed item that starts a halt.

    Repeals ("Pembukaan/Pencabutan"), recovery-plan filings and progress reports mention
    suspension too; only the imposition is a new halt.
    """
    title = title or ''
    return bool(GENERAL_IMPOSE.search(title)) and not (
        GENERAL_RELIEF.search(title) or GENERAL_NOISE.search(title))


def table_row(text: str, symbol: str, announced: str | None = None,
              known_codes: set[str] | None = None) -> tuple[str | None, str | None, str | None]:
    """Date and cause from a tabular suspension notice (general announcement feed).

    These notices carry no decision clause: the exchange states the halt in a table whose
    columns are "Kode Efek / Nama Emiten / Penyebab Suspensi / Tanggal Mulai Suspensi". The
    PDF text puts each cell on its own line, so the row is read cell by cell:
      * the date can be one cell, two ("08 November 2023") or three ("24" / "November" / "2026");
      * one cell can hold two dates ("02 April 2026 24 September 2026"): the earlier one is a
        previous halt or the letter date, so the candidate closest to `announced` wins
        (falling back to the last one when `announced` is unknown);
      * a line that is another known ticker starts the next company's row, which bounds the
        window and keeps one row from leaking into the next (a company name can contain
        four capitals such as "SMBC", so only real tickers may end the window).

    Returns (iso_date, reason, evidence) or (None, None, None).
    """
    ticker = symbol.replace('.JK', '')
    lines = [' '.join(line.split()) for line in text.split('\n')]
    for index, line in enumerate(lines):
        if line != ticker:
            continue
        window = []
        for cell in lines[index + 1:index + 1 + TABLE_WINDOW]:
            if known_codes and cell in known_codes:
                break                      # next company's row
            window.append(cell)
        name_end = next((i for i, cell in enumerate(window) if re.search(r'\bTbk\b', cell)), None)
        cause_from = (name_end + 1) if name_end is not None else 0

        candidates: list[tuple[str, int]] = []
        for offset in range(len(window)):
            joined = ' '.join(window[offset:offset + 3])
            for match in TABLE_DATE_ID.finditer(joined):
                iso = _iso(match.group(3), match.group(2), match.group(1))
                if iso:
                    candidates.append((iso, offset))
            for match in TABLE_DATE_NUM.finditer(joined):
                iso = _iso(match.group(3), str(int(match.group(2))), match.group(1))
                if iso:
                    candidates.append((iso, offset))
        if not candidates:
            continue
        if announced:
            iso, offset = min(candidates, key=lambda c: abs((_day(c[0]) - _day(announced)).days))
        else:
            iso, offset = candidates[-1]

        cells = [c for c in window[cause_from:offset] if not TABLE_SKIP_CELL.match(c)]
        # The table wraps mid-word ("Kelangsunga" / "n Usaha"): glue single-character
        # fragments back on so the stored reason reads as the PDF meant it.
        joined_cells: list[str] = []
        for cell in cells:
            if joined_cells and len(cell) <= 1:
                joined_cells[-1] += cell
            elif joined_cells and re.match(r'^\S\s', cell):     # "n Usaha (Going Concern)"
                joined_cells[-1] += cell[0]
                tail = cell[2:].strip()
                if tail:
                    joined_cells.append(tail)
            else:
                joined_cells.append(cell)
        cause = ' '.join(joined_cells)
        # Letter references and date fragments are not a cause.
        cause = re.sub(r'\bPeng-[A-Z/0-9-]+|[0-9]{5}/BEI\.\S*|\b\d{1,2}\s+[A-Za-z]+\s+\d{4}\b', ' ', cause)
        cause = re.sub(r'\s{2,}', ' ', cause).strip(' .,;-')
        reason = cause[:180].strip(' .;-') or None
        return iso, reason, f'{ticker} table row, start {iso}'
    return None, None, None

def parse_reason(text: str, symbol: str) -> tuple[str | None, str | None, str | None]:
    """(reason text, family, matched phrase). Title text is never used."""
    low = _flat(text).lower()
    for phrase, family, template in REASONS:
        if phrase in low:
            return template.format(symbol=symbol), family, phrase
    return None, None, None


# IDX files repeals under the same ">1 Code" flag as halts (20 of them in the current
# feed). They carry no decision block, so the subject line is what identifies them.
REPEAL = re.compile(r'pencabutan\s+(?:penghentian\s+sementara|suspensi)'
                    r'|pembukaan\s+kembali'
                    r'|penyesuaian\s+atas\s+penghentian\s+sementara', re.I)
# "Melakukan suspensi" imposes a halt; "tetap melakukan" keeps one. Anything else in the
# block (membuka/mencabut/menyesuaikan) is relief, even when the subject says repeal.
IMPOSES = re.compile(r'melakukan\s+(?:suspensi|penghentian)|tetap\s+melakukan', re.I)

def is_unsuspension(text: str) -> bool:
    """True when the FIRST decision clause opens a suspension.

    Later clauses may re-suspend (HDTX does), but a notice whose first act is
    "Membuka penghentian sementara" is not a new halt.
    """
    block = decision_block(text) or ''
    if REPEAL.search(' '.join(text.split())[:600]) and not IMPOSES.search(block):
        # A halt can cite an earlier repeal in its references, and a partial repeal still
        # says "membuka penghentian sementara" - only an imposing decision wins.
        return True
    if not block:
        return False
    first = re.split(r'(?:^|\s)2\.\s', block, maxsplit=1)[0].lower()
    return 'membuka penghentian sementara' in first


def parse_mass_list(text: str) -> list[tuple[str, str]]:
    """(ticker, status) pairs from a multi-company table; status may be ''.

    The table arrives in three shapes: a ticker alone, "10. KARW", and
    "KARW PT Meratus Jasa Prima Tbk" with the number on the line above. All three are
    a ticker, so a notice's list reads the same however the PDF wrapped it.
    """
    lines = [' '.join(line.split()) for line in text.split('\n')]
    found: dict[str, str] = {}
    for index, line in enumerate(lines):
        bare = re.fullmatch(r'(?:\d+\.\s*)?([A-Z]{4})', line)
        numbered = re.match(r'^\d+\.\s*([A-Z]{4})\b', line)
        named = re.match(r'^([A-Z]{4})\s+PT\b', line)
        hit = bare or numbered or named
        if not hit:
            continue
        ticker = hit.group(1)
        status = ''
        for probe in lines[index:index + 4]:
            hit = re.search(r'\b(Active|Suspended)\b', probe)
            if hit:
                status = hit.group(1)
                break
        found.setdefault(ticker, status)
    return list(found.items())


def extract_announcement(text: str, kode: str, announced: str | None,
                         allowed_symbols: set[str],
                         next_session: Callable[[str], str] | None = None) -> Extraction:
    """Route one announcement to rows or to a verdict. Never invents data."""
    kode = str(kode or '').strip()
    multi = kode.startswith('>1')

    if multi:
        # Some single-company notices are flagged multi: fall back to the first ticker
        # in parentheses (company codes come before warrant codes) before calling the
        # document a broken table.
        table = parse_mass_list(text)
        if not table:
            first = re.search(r'\(([A-Z]{4})\)', text)
            if first:
                kode, multi = first.group(1), False
        if multi and not table:
            return Extraction('PARSE_FAILED', detail='mass list without tickers')

    if not multi and f'{kode}.JK' not in allowed_symbols:
        return Extraction('NON_EQUITY', detail=kode)
    if is_unsuspension(text):
        return Extraction('UNSUSPENSION', detail='first clause opens a suspension')

    symbol_for_table = f'{kode}.JK'
    known = {c.replace('.JK', '') for c in allowed_symbols}
    table_date, table_reason, table_evidence = (None, None, None) if multi else table_row(
        text, symbol_for_table, announced, known)

    raw_date, evidence, kind = parse_effective_date(text, announced, None)
    if kind == 'unresolved' and next_session:
        # mid-session halt: the first fully halted session is the next one
        date, kind = next_session(raw_date), 'mid_session'
    else:
        date = raw_date
    if not date and table_date:
        # Tabular general-feed notice: the table states the start date and the cause.
        reason = table_reason or 'Penghentian sementara perdagangan Efek (pengumuman Bursa)'
        return Extraction('OK_START',
                          [Row(symbol_for_table, table_date, reason, 'table', table_evidence,
                               table_date)],
                          table_evidence, 'table')

    if not date:
        # A date-less mass list still names the companies it halts. Carry the tickers
        # so the ledger can show them; the date stays unset rather than guessed.
        named = [Row(f'{t}.JK', None, None, '', evidence, None)
                 for t, _status in (table if multi else [])]
        return Extraction('NO_DATE', named, evidence, kind)

    if multi:
        if not table:
            return Extraction('PARSE_FAILED', detail='mass list without tickers')
        reason, family, phrase = parse_reason(text, 'Efek')
        if not reason:
            return Extraction('NO_REASON',
                              [Row(f'{t}.JK', date, None, '', evidence, raw_date)
                               for t, _status in table],
                              evidence, f'{len(table)} tickers, no cause')
        # A board placement is not a halt. The 2026-07-01 notice is a halt on board
        # names, so it carries its own reason family ('with active trading status')
        # and never reaches this branch.
        if family in BOARD_STATUS_FAMILIES:
            block_text = decision_block(text) or ''
            clause = ' '.join(re.split(r'\bNo\.|\bTicker\b|\bKode\b', block_text,
                                       maxsplit=1)[0].split())[:300]
            if not DECISION_SUSPENDS.search(clause):
                return Extraction('BOARD_STATUS', detail=f'{len(table)} tickers, board placement')
        # '' is an unreadable status, not "already suspended": the 2026-06-30 notice has
        # no parseable status column at all. Only an explicit "Suspended" drops a ticker;
        # the L4 gate then keeps the ones that really stopped trading on that date.
        active = [t for t, status in table if status != 'Suspended']
        if not active:
            return Extraction('OK_CONTINUATION',
                              detail=f'{len(table)} tickers already suspended')
        rows = [Row(f'{t}.JK', date, reason, family, evidence, raw_date)
                for t in active if f'{t}.JK' in allowed_symbols]
        skipped = [t for t in active if f'{t}.JK' not in allowed_symbols]
        if not rows:
            return Extraction('NON_EQUITY', detail=f'{len(skipped)} active tickers outside profile')
        return Extraction('OK_START', rows, evidence,
                          detail=f'{len(rows)} of {len(table)} tickers; skipped {len(skipped)}')

    symbol = f'{kode}.JK'
    if symbol not in allowed_symbols:
        return Extraction('NON_EQUITY', detail=symbol)
    reason, family, phrase = parse_reason(text, symbol)
    if not reason:
        return Extraction('NO_REASON', evidence=evidence)
    return Extraction('OK_START', [Row(symbol, date, reason, family, evidence, raw_date)],
                      evidence, detail=kind)
