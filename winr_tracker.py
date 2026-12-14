import os
import sys
import time
import json
import math
import fcntl
import sqlite3
import argparse
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple, Any
import requests

# ==============================================================================
# PARAMS - MODIFICA QUESTA SEZIONE PER ADATTARE IL BOT
# ==============================================================================
PARAMS = {
    # Nome del progetto mostrato nella dashboard
    "PROJECT_NAME": "WINR Arbitrum Whale Monitor",

    # Wallet iniziali da monitorare (puoi aggiungerne altri anche dalla dashboard)
    "WATCHED_WALLETS": [
        {
            "address": "0x44901d117D1149659585F23F066689C406f1cfc8",
            "label": "Wallet Principale (Target)",
        }
    ],

    # Indirizzo contratto token WINR su Arbitrum One
    "TOKEN_ADDRESS": "0xD77B108d4f6cefaa0Cae9506A934e825BEccA46E",
    "TOKEN_SYMBOL": "WINR",
    "TOKEN_DECIMALS": 18,

    # ID CoinGecko per prezzo attuale e circulating supply
    "COINGECKO_COIN_ID": "winr-protocol",
    "DEFILLAMA_CHAIN_PREFIX": "arbitrum",

    # Supply circolante di fallback se CoinGecko fosse temporaneamente irraggiungibile
    "FALLBACK_CIRCULATING_SUPPLY": 565000000.0,

    # Frequenza monitoraggio automatico in ore
    "SYNC_INTERVAL_HOURS": 12,

    # Blocco Arbitrum di partenza alla prima scansione (circa lancio WINR marzo 2023)
    "START_BLOCK": 68000000,

    # Opzionale: API key gratuita Etherscan/Arbiscan (se vuota usa Blockscout e Routescan gratis)
    "ETHERSCAN_API_KEY": "",

    # Indexer API compatibili Etherscan per Arbitrum One (senza chiavi API)
    "INDEXER_APIS": [
        "https://arbitrum.blockscout.com/api",
        "https://api.routescan.io/v2/network/mainnet/evm/42161/etherscan/api",
    ],

    # Dimensione blocco per eventuale fallback eth_getLogs
    "LOG_CHUNK_SIZE": 45000,

    # Endpoint RPC Arbitrum One (con fallback automatico in caso di timeout)
    "ARBITRUM_RPCS": [
        "https://arbitrum-one-rpc.publicnode.com",
        "https://arb1.arbitrum.io/rpc",
    ],

    # Percorso file database SQLite e file di lock
    "DB_PATH": os.path.join(os.path.dirname(os.path.abspath(__file__)), "winr_monitor.db"),
    "LOCK_PATH": os.path.join(os.path.dirname(os.path.abspath(__file__)), ".winr_sync.lock"),
}
# ==============================================================================

DB_PATH = PARAMS["DB_PATH"]

# Eventi standard ERC-20 e token di pagamento su Arbitrum One
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

STABLECOINS_ARBITRUM = {
    "0xaf88d065e77c8cc2239327c5edb3a432268e5831": 6,   # USDC Native
    "0xff970a61a04b1ca14834a43f5de4533ebddb5cc8": 6,   # USDC.e Bridged
    "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": 6,   # USDT
    "0xda10009cbd5d07dd0cecc66161fc93d7c9000da1": 18,  # DAI
}

WETH_ARBITRUM = "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("winr_tracker")


def parse_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    if isinstance(val, int):
        return val
    s = str(val).strip()
    if s.startswith("0x") or s.startswith("0X"):
        return int(s, 16)
    return int(s)


def get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db() -> None:
    conn = get_db_connection()
    with conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS wallets (
                address TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                last_synced_block INTEGER NOT NULL,
                live_balance_winr REAL NOT NULL DEFAULT 0.0,
                added_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS transactions (
                tx_hash TEXT NOT NULL,
                log_index INTEGER NOT NULL,
                block_number INTEGER NOT NULL,
                timestamp INTEGER NOT NULL,
                from_addr TEXT NOT NULL,
                to_addr TEXT NOT NULL,
                from_is_contract INTEGER NOT NULL DEFAULT 0,
                to_is_contract INTEGER NOT NULL DEFAULT 0,
                amount_winr REAL NOT NULL,
                price_usd REAL NOT NULL DEFAULT 0.0,
                stablecoin_usd_out REAL NOT NULL DEFAULT 0.0,
                stablecoin_usd_in REAL NOT NULL DEFAULT 0.0,
                eth_or_other_swap INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (tx_hash, log_index)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS address_meta (
                address TEXT PRIMARY KEY,
                is_contract INTEGER NOT NULL,
                checked_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS block_cache (
                block_number INTEGER PRIMARY KEY,
                timestamp INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS system_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )

        # Inserisce i wallet configurati in PARAMS se non ancora presenti
        now_iso = datetime.now(timezone.utc).isoformat()
        for w in PARAMS["WATCHED_WALLETS"]:
            addr = w["address"].strip().lower()
            label = w.get("label", addr[:10])
            conn.execute(
                """
                INSERT OR IGNORE INTO wallets (address, label, is_active, last_synced_block, live_balance_winr, added_at)
                VALUES (?, ?, 1, ?, 0.0, ?)
                """,
                (addr, label, int(PARAMS["START_BLOCK"]), now_iso),
            )
    conn.close()


def rpc_call(method: str, params: list, retries: int = 3) -> Any:
    rpcs = PARAMS["ARBITRUM_RPCS"]
    last_err = None
    for attempt in range(retries):
        for rpc_url in rpcs:
            try:
                payload = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": method,
                    "params": params,
                }
                resp = requests.post(rpc_url, json=payload, timeout=20)
                if resp.status_code != 200:
                    last_err = f"HTTP {resp.status_code} da {rpc_url}"
                    continue
                data = resp.json()
                if "error" in data and data["error"] is not None:
                    last_err = f"RPC error {data['error']} da {rpc_url}"
                    continue
                return data.get("result")
            except Exception as exc:
                last_err = str(exc)
                continue
        time.sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"Chiamata RPC fallita ({method}): {last_err}")


def get_latest_block() -> int:
    res = rpc_call("eth_blockNumber", [])
    return int(res, 16)


def pad_topic_address(address: str) -> str:
    clean = address.lower().replace("0x", "").zfill(64)
    return "0x" + clean


def unpad_topic_address(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def is_contract_address(conn: sqlite3.Connection, address: str) -> bool:
    addr = address.lower()
    if addr == "0x0000000000000000000000000000000000000000":
        return False
    row = conn.execute(
        "SELECT is_contract FROM address_meta WHERE address = ?", (addr,)
    ).fetchone()
    if row is not None:
        return bool(row["is_contract"])

    code = rpc_call("eth_getCode", [addr, "latest"])
    is_ctr = 1 if (code and code != "0x" and len(code) > 2) else 0
    with conn:
        conn.execute(
            "INSERT OR REPLACE INTO address_meta (address, is_contract, checked_at) VALUES (?, ?, ?)",
            (addr, is_ctr, datetime.now(timezone.utc).isoformat()),
        )
    return bool(is_ctr)


def get_block_timestamp(conn: sqlite3.Connection, block_number: int) -> int:
    row = conn.execute(
        "SELECT timestamp FROM block_cache WHERE block_number = ?", (block_number,)
    ).fetchone()
    if row is not None:
        return int(row["timestamp"])

    blk = rpc_call("eth_getBlockByNumber", [hex(block_number), False])
    ts = int(blk["timestamp"], 16)
    with conn:
        conn.execute(
            "INSERT OR REPLACE INTO block_cache (block_number, timestamp) VALUES (?, ?)",
            (block_number, ts),
        )
    return ts


def get_erc20_balance(token_address: str, wallet_address: str, decimals: int = 18) -> float:
    data = "0x70a08231" + wallet_address.lower().replace("0x", "").zfill(64)
    res = rpc_call("eth_call", [{"to": token_address.lower(), "data": data}, "latest"])
    if not res or res == "0x":
        return 0.0
    raw_val = int(res, 16)
    return raw_val / (10 ** decimals)


def fetch_transfers_from_indexer(
    base_url: str,
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
    api_key: str = "",
) -> List[Dict[str, Any]]:
    """
    Scarica tutti i trasferimenti ERC-20 del token per un wallet tramite API compatibile Etherscan
    (Blockscout, Routescan o Etherscan V2) con paginazione automatica.
    """
    normalized: List[Dict[str, Any]] = []
    tx_counter: Dict[str, int] = {}
    page = 1
    offset = 1000

    while True:
        req_params: Dict[str, Any] = {
            "module": "account",
            "action": "tokentx",
            "contractaddress": token_address.lower(),
            "address": wallet_address.lower(),
            "startblock": start_block,
            "endblock": end_block,
            "page": page,
            "offset": offset,
            "sort": "asc",
        }
        if api_key:
            req_params["apikey"] = api_key

        resp = requests.get(base_url, params=req_params, timeout=25)
        if resp.status_code != 200:
            raise RuntimeError(f"HTTP {resp.status_code} da {base_url}")

        data = resp.json()
        status = str(data.get("status", ""))
        message = str(data.get("message", ""))
        result = data.get("result")

        if status == "0":
            msg_lower = (message + " " + str(result)).lower()
            if "no transactions found" in msg_lower or "no token transfers found" in msg_lower:
                return normalized
            raise RuntimeError(f"Indexer error ({base_url}): {message} - {result}")

        if not isinstance(result, list):
            raise RuntimeError(f"Risposta non valida da {base_url}: {data}")

        for item in result:
            txh = str(item.get("hash", "")).lower()
            if not txh:
                continue
            if "logIndex" in item and item["logIndex"] not in (None, ""):
                lidx = parse_int(item["logIndex"])
            else:
                lidx = tx_counter.get(txh, 0)
                tx_counter[txh] = lidx + 1

            normalized.append(
                {
                    "tx_hash": txh,
                    "log_index": lidx,
                    "block_number": parse_int(item.get("blockNumber")),
                    "timestamp": parse_int(item.get("timeStamp")),
                    "from_addr": str(item.get("from", "")).lower(),
                    "to_addr": str(item.get("to", "")).lower(),
                    "raw_value": parse_int(item.get("value")),
                }
            )

        if len(result) < offset:
            break
        page += 1
        time.sleep(0.25)

    return normalized


def fetch_logs_range_rpc(
    token_address: str,
    from_block: int,
    to_block: int,
    topics: list,
) -> List[dict]:
    all_logs: List[dict] = []
    current = from_block
    chunk = int(PARAMS["LOG_CHUNK_SIZE"])

    while current <= to_block:
        end = min(current + chunk - 1, to_block)
        filter_obj = {
            "address": token_address.lower(),
            "fromBlock": hex(current),
            "toBlock": hex(end),
            "topics": topics,
        }
        try:
            logs = rpc_call("eth_getLogs", [filter_obj], retries=2)
            if logs:
                all_logs.extend(logs)
            current = end + 1
        except Exception as exc:
            if chunk > 2000:
                chunk = max(2000, chunk // 2)
                logger.warning(f"Riduco chunk eth_getLogs a {chunk} blocchi ({exc})")
            else:
                raise
    return all_logs


def fetch_wallet_transfers(
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
) -> List[Dict[str, Any]]:
    """
    Recupera i trasferimenti WINR del wallet provando prima gli indexer storici (veloci, 1 chiamata)
    e ricadendo su eth_getLogs solo se nessun indexer risponde.
    """
    candidates: List[Tuple[str, str]] = []
    api_key = str(PARAMS.get("ETHERSCAN_API_KEY", "")).strip()
    if api_key:
        candidates.append(("https://api.etherscan.io/v2/api?chainid=42161", api_key))

    for url in PARAMS.get("INDEXER_APIS", []):
        candidates.append((url, ""))

    for idx_url, key in candidates:
        try:
            events = fetch_transfers_from_indexer(
                idx_url, token_address, wallet_address, start_block, end_block, key
            )
            logger.info(f"Scaricati {len(events)} movimenti tramite {idx_url}")
            return events
        except Exception as exc:
            logger.warning(f"Indexer {idx_url} non riuscito ({exc}), provo il successivo...")

    # Fallback su RPC eth_getLogs
    logger.info("Uso fallback RPC eth_getLogs...")
    padded_w = pad_topic_address(wallet_address)
    logs_in = fetch_logs_range_rpc(
        token_address, start_block, end_block, [TRANSFER_TOPIC, None, padded_w]
    )
    logs_out = fetch_logs_range_rpc(
        token_address, start_block, end_block, [TRANSFER_TOPIC, padded_w, None]
    )

    normalized: List[Dict[str, Any]] = []
    for lg in logs_in + logs_out:
        topics = lg.get("topics", [])
        if len(topics) < 3:
            continue
        ts = parse_int(lg.get("blockTimestamp"), 0)
        normalized.append(
            {
                "tx_hash": lg["transactionHash"].lower(),
                "log_index": parse_int(lg["logIndex"]),
                "block_number": parse_int(lg["blockNumber"]),
                "timestamp": ts,
                "from_addr": unpad_topic_address(topics[1]),
                "to_addr": unpad_topic_address(topics[2]),
                "raw_value": parse_int(lg.get("data", "0x0")),
            }
        )
    return normalized


def get_historical_price_usd(timestamp: int) -> float:
    ts_rounded = (timestamp // 60) * 60
    coin_key = f"{PARAMS['DEFILLAMA_CHAIN_PREFIX']}:{PARAMS['TOKEN_ADDRESS']}"
    url = f"https://coins.llama.fi/prices/historical/{ts_rounded}/{coin_key}"
    try:
        resp = requests.get(url, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            coins = data.get("coins", {})
            for k, v in coins.items():
                if k.lower() == coin_key.lower() and "price" in v:
                    return float(v["price"])
    except Exception as exc:
        logger.warning(f"Errore recupero prezzo storico DefiLlama per ts {timestamp}: {exc}")
    return 0.0


def inspect_tx_swap_flows(tx_hash: str, wallet_addr: str) -> Tuple[float, float, int]:
    """
    Analizza la ricevuta della transazione per capire se nello stesso tx
    il wallet ha speso o incassato stablecoin o WETH/ETH (swap su DEX).
    Ritorna: (stablecoin_usd_out, stablecoin_usd_in, eth_or_other_swap)
    """
    w_addr = wallet_addr.lower()
    stable_out = 0.0
    stable_in = 0.0
    eth_swap = 0

    try:
        receipt = rpc_call("eth_getTransactionReceipt", [tx_hash], retries=2)
        if not receipt:
            return 0.0, 0.0, 0

        for log in receipt.get("logs", []):
            topics = log.get("topics", [])
            if len(topics) >= 3 and topics[0].lower() == TRANSFER_TOPIC:
                token_ctr = log.get("address", "").lower()
                src = unpad_topic_address(topics[1])
                dst = unpad_topic_address(topics[2])
                raw_val = int(log.get("data", "0x0"), 16)

                if token_ctr in STABLECOINS_ARBITRUM:
                    dec = STABLECOINS_ARBITRUM[token_ctr]
                    usd_amt = raw_val / (10 ** dec)
                    if src == w_addr:
                        stable_out += usd_amt
                    elif dst == w_addr:
                        stable_in += usd_amt
                elif token_ctr == WETH_ARBITRUM:
                    if src == w_addr or dst == w_addr:
                        eth_swap = 1

        if stable_out == 0.0 and stable_in == 0.0 and eth_swap == 0:
            tx_obj = rpc_call("eth_getTransactionByHash", [tx_hash], retries=2)
            if tx_obj:
                val_wei = int(tx_obj.get("value", "0x0"), 16)
                if val_wei > 0:
                    eth_swap = 1

    except Exception as exc:
        logger.warning(f"Impossibile ispezionare receipt {tx_hash}: {exc}")

    return stable_out, stable_in, eth_swap


def get_market_data(force_refresh: bool = False) -> Dict[str, Any]:
    """
    Recupera prezzo attuale WINR (USD/EUR), variazione 24h e circulating supply
    da CoinGecko con cache in SQLite e fallback su DefiLlama.
    """
    init_db()
    conn = get_db_connection()

    cached_row = conn.execute(
        "SELECT value FROM system_state WHERE key = 'market_cache'"
    ).fetchone()
    cached_data = json.loads(cached_row["value"]) if cached_row else None

    if cached_data and not force_refresh:
        age = time.time() - cached_data.get("fetched_at", 0)
        if age < 180:
            conn.close()
            return cached_data

    price_usd = 0.0
    price_eur = 0.0
    change_24h = 0.0
    circulating_supply = float(PARAMS["FALLBACK_CIRCULATING_SUPPLY"])
    source = "cache"

    if cached_data:
        price_usd = cached_data.get("price_usd", 0.0)
        price_eur = cached_data.get("price_eur", 0.0)
        change_24h = cached_data.get("change_24h", 0.0)
        circulating_supply = cached_data.get("circulating_supply", circulating_supply)

    # 1. Tentativo primario su CoinGecko
    try:
        cg_url = (
            f"https://api.coingecko.com/api/v3/coins/{PARAMS['COINGECKO_COIN_ID']}"
            "?localization=false&tickers=false&market_data=true"
            "&community_data=false&developer_data=false&sparkline=false"
        )
        resp = requests.get(cg_url, timeout=15)
        if resp.status_code == 200:
            md = resp.json().get("market_data", {})
            p_usd = md.get("current_price", {}).get("usd")
            p_eur = md.get("current_price", {}).get("eur")
            c_24 = md.get("price_change_percentage_24h")
            c_sup = md.get("circulating_supply")
            if p_usd:
                price_usd = float(p_usd)
                price_eur = float(p_eur) if p_eur else price_usd * 0.92
                change_24h = float(c_24) if c_24 is not None else 0.0
                if c_sup and float(c_sup) > 0:
                    circulating_supply = float(c_sup)
                source = "CoinGecko"
    except Exception as exc:
        logger.warning(f"CoinGecko non disponibile: {exc}")

    # 2. Fallback prezzo live su DefiLlama se CoinGecko non ha risposto
    if source != "CoinGecko":
        try:
            coin_key = f"{PARAMS['DEFILLAMA_CHAIN_PREFIX']}:{PARAMS['TOKEN_ADDRESS']}"
            dl_url = f"https://coins.llama.fi/prices/current/{coin_key}"
            resp = requests.get(dl_url, timeout=12)
            if resp.status_code == 200:
                coins = resp.json().get("coins", {})
                for k, v in coins.items():
                    if k.lower() == coin_key.lower() and "price" in v:
                        price_usd = float(v["price"])
                        if price_eur == 0.0:
                            price_eur = price_usd * 0.92
                        source = "DefiLlama"
        except Exception as exc:
            logger.warning(f"DefiLlama live non disponibile: {exc}")

    result = {
        "price_usd": price_usd,
        "price_eur": price_eur,
        "change_24h": change_24h,
        "circulating_supply": circulating_supply,
        "source": source,
        "fetched_at": time.time(),
    }

    if price_usd > 0:
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO system_state (key, value) VALUES ('market_cache', ?)",
                (json.dumps(result),),
            )
    conn.close()
    return result


def is_sync_running() -> bool:
    lock_file = open(PARAMS["LOCK_PATH"], "w")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()
        return False
    except IOError:
        lock_file.close()
        return True


def run_sync(force: bool = True) -> Dict[str, Any]:
    """
    Esegue la sincronizzazione incrementale su Arbitrum per tutti i wallet attivi.
    """
    init_db()
    lock_file = open(PARAMS["LOCK_PATH"], "w")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except IOError:
        lock_file.close()
        return {"status": "busy", "message": "Sincronizzazione gia in corso.", "new_txs": 0}

    try:
        conn = get_db_connection()
        latest_block = get_latest_block()
        token_addr = PARAMS["TOKEN_ADDRESS"].lower()
        decimals = int(PARAMS["TOKEN_DECIMALS"])

        wallets = conn.execute(
            "SELECT address, label, last_synced_block FROM wallets WHERE is_active = 1"
        ).fetchall()

        total_new_events = 0

        for w in wallets:
            w_addr = w["address"].lower()
            start_blk = int(w["last_synced_block"]) + 1
            if start_blk <= latest_block:
                logger.info(
                    f"Scansione {w['label']} ({w_addr[:10]}...) blocchi {start_blk} -> {latest_block}"
                )

                raw_list = fetch_wallet_transfers(token_addr, w_addr, start_blk, latest_block)

                # Deduplica per (tx_hash, log_index)
                dedup_events: Dict[Tuple[str, int], Dict[str, Any]] = {}
                for ev in raw_list:
                    dedup_events[(ev["tx_hash"], ev["log_index"])] = ev

                sorted_events = sorted(
                    dedup_events.values(),
                    key=lambda x: (x["block_number"], x["log_index"]),
                )

                for ev in sorted_events:
                    txh = ev["tx_hash"]
                    lidx = ev["log_index"]
                    exists = conn.execute(
                        "SELECT 1 FROM transactions WHERE tx_hash = ? AND log_index = ?",
                        (txh, lidx),
                    ).fetchone()
                    if exists:
                        continue

                    blk_num = ev["block_number"]
                    src = ev["from_addr"]
                    dst = ev["to_addr"]
                    amount_winr = ev["raw_value"] / (10 ** decimals)

                    if amount_winr <= 0:
                        continue

                    ts = ev["timestamp"] if ev["timestamp"] > 0 else get_block_timestamp(conn, blk_num)

                    src_is_ctr = 1 if is_contract_address(conn, src) else 0
                    dst_is_ctr = 1 if is_contract_address(conn, dst) else 0

                    # Ispeziona ricevuta per rilevare swap con stablecoin o WETH/ETH
                    ref_wallet = dst if dst == w_addr else src
                    s_out, s_in, eth_swp = inspect_tx_swap_flows(txh, ref_wallet)

                    # Recupera prezzo storico al timestamp esatto del blocco
                    hist_price = get_historical_price_usd(ts)
                    if hist_price == 0.0:
                        if s_out > 0:
                            hist_price = s_out / amount_winr
                        elif s_in > 0:
                            hist_price = s_in / amount_winr

                    with conn:
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO transactions (
                                tx_hash, log_index, block_number, timestamp,
                                from_addr, to_addr, from_is_contract, to_is_contract,
                                amount_winr, price_usd, stablecoin_usd_out, stablecoin_usd_in,
                                eth_or_other_swap
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                txh,
                                lidx,
                                blk_num,
                                ts,
                                src,
                                dst,
                                src_is_ctr,
                                dst_is_ctr,
                                amount_winr,
                                hist_price,
                                s_out,
                                s_in,
                                eth_swp,
                            ),
                        )
                    total_new_events += 1
                    time.sleep(0.06)

            # Aggiorna saldo live on-chain e ultimo blocco sincronizzato per questo wallet
            live_bal = get_erc20_balance(token_addr, w_addr, decimals)
            with conn:
                conn.execute(
                    """
                    UPDATE wallets
                    SET last_synced_block = ?, live_balance_winr = ?
                    WHERE address = ?
                    """,
                    (latest_block, live_bal, w_addr),
                )

        # Aggiorna dati di mercato e timestamp ultimo monitoraggio
        get_market_data(force_refresh=True)
        now_utc = datetime.now(timezone.utc).isoformat()
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO system_state (key, value) VALUES ('last_sync_utc', ?)",
                (now_utc,),
            )
            conn.execute(
                "INSERT OR REPLACE INTO system_state (key, value) VALUES ('latest_block', ?)",
                (str(latest_block),),
            )

        conn.close()
        logger.info(f"Sincronizzazione completata. Nuovi eventi indicizzati: {total_new_events}")
        return {
            "status": "ok",
            "message": f"
