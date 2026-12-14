import os
import sys
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Dict, List, Tuple, Any
import requests

# ==============================================================================
# PARAMS - MODIFICA QUESTA SEZIONE PER ADATTARE IL BOT
# ==============================================================================
PARAMS = {
    # Titolo mostrato nella dashboard
    "PROJECT_NAME": "WINR Arbitrum Whale Monitor",

    # Wallet iniziali da monitorare (puoi aggiungerne altri anche dalla dashboard)
    "WATCHED_WALLETS": [
        {
            "address": "0x44901d117D1149659585F23F066689C406f1cfc8",
            "label": "Wallet Principale (Target)",
        }
    ],

    # Contratto token WINR su Arbitrum One
    "TOKEN_ADDRESS": "0xD77B108d4f6cefaa0Cae9506A934e825BEccA46E",
    "TOKEN_SYMBOL": "WINR",
    "TOKEN_DECIMALS": 18,

    # Dati di mercato CoinGecko e DefiLlama
    "COINGECKO_COIN_ID": "winr-protocol",
    "DEFILLAMA_CHAIN_PREFIX": "arbitrum",
    "FALLBACK_CIRCULATING_SUPPLY": 565000000.0,

    # Intervallo scansione automatica mostrato nella dashboard (in ore)
    "SYNC_INTERVAL_HOURS": 24,

    # Blocco Arbitrum di partenza alla prima scansione
    "START_BLOCK": 68000000,

    # Opzionale: API key gratuita Etherscan/Arbiscan (se vuota usa Blockscout e RPC Arbitrum)
    "ETHERSCAN_API_KEY": "",

    # Indexer storici compatibili Etherscan per Arbitrum One
    "INDEXER_APIS": [
        "https://arbitrum.blockscout.com/api",
    ],

    # RPC pubblici Arbitrum One per saldi live, log e ricevute transazioni
    "ARBITRUM_RPCS": [
        "https://arb1.arbitrum.io/rpc",
        "https://arbitrum-one-rpc.publicnode.com",
        "https://arbitrum.drpc.org",
        "https://1rpc.io/arb",
    ],

    # File di stato incrementale e output JSON per la dashboard
    "STATE_FILE": "data/state.json",
    "OUTPUT_JSON": "docs/data.json",
}
# ==============================================================================

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

STABLECOINS_ARBITRUM = {
    "0xaf88d065e77c8cc2239327c5edb3a432268e5831": 6,   # USDC Native
    "0xff970a61a04b1ca14834a43f5de4533ebddb5cc8": 6,   # USDC.e Bridged
    "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": 6,   # USDT
    "0xda10009cbd5d07dd0cecc66161fc93d7c9000da1": 18,  # DAI
}

WETH_ARBITRUM = "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"


def log_msg(text: str) -> None:
    print(text, flush=True)


def parse_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    if isinstance(val, int):
        return val
    s = str(val).strip()
    if s.startswith("0x") or s.startswith("0X"):
        return int(s, 16)
    return int(s)


def pad_topic_address(address: str) -> str:
    clean = address.lower().replace("0x", "").zfill(64)
    return "0x" + clean


def unpad_topic_address(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def load_state() -> Dict[str, Any]:
    path = PARAMS["STATE_FILE"]
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            state = json.load(f)
    else:
        state = {}

    state.setdefault("wallets", {})
    state.setdefault("transactions", {})
    state.setdefault("address_meta", {})
    state.setdefault("block_cache", {})
    state.setdefault("price_cache", {})

    # Assicura che i wallet definiti in PARAMS siano presenti
    for w in PARAMS["WATCHED_WALLETS"]:
        addr = w["address"].strip().lower()
        if addr not in state["wallets"]:
            state["wallets"][addr] = {
                "address": addr,
                "label": w.get("label", addr[:10]),
                "last_synced_block": int(PARAMS["START_BLOCK"]),
                "live_balance_winr": 0.0,
            }
        else:
            state["wallets"][addr]["label"] = w.get("label", state["wallets"][addr]["label"])

    # Eventuale nuovo wallet passato manualmente da GitHub Actions
    extra_addr = os.environ.get("ADD_WALLET", "").strip().lower()
    extra_label = os.environ.get("ADD_WALLET_LABEL", "").strip()
    if extra_addr.startswith("0x") and len(extra_addr) == 42:
        if extra_addr not in state["wallets"]:
            state["wallets"][extra_addr] = {
                "address": extra_addr,
                "label": extra_label or ("Collegato " + extra_addr[:8]),
                "last_synced_block": int(PARAMS["START_BLOCK"]),
                "live_balance_winr": 0.0,
            }
        elif extra_label:
            state["wallets"][extra_addr]["label"] = extra_label

    return state


def save_state(state: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(PARAMS["STATE_FILE"]), exist_ok=True)
    with open(PARAMS["STATE_FILE"], "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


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
                resp = requests.post(rpc_url, json=payload, headers=BROWSER_HEADERS, timeout=15)
                if resp.status_code != 200:
                    last_err = "HTTP " + str(resp.status_code) + " da " + rpc_url
                    continue
                data = resp.json()
                if "error" in data and data["error"] is not None:
                    last_err = str(data["error"]) + " da " + rpc_url
                    continue
                return data.get("result")
            except Exception as exc:
                last_err = str(exc)
                continue
        time.sleep(0.3 * (attempt + 1))
    raise RuntimeError("RPC call failed (" + method + "): " + str(last_err))


def get_latest_block() -> int:
    res = rpc_call("eth_blockNumber", [])
    return int(res, 16)


def is_contract_address(state: Dict[str, Any], address: str) -> bool:
    addr = address.lower()
    if addr == "0x0000000000000000000000000000000000000000":
        return False
    if addr in state["address_meta"]:
        return bool(state["address_meta"][addr])

    code = rpc_call("eth_getCode", [addr, "latest"])
    is_ctr = bool(code and code != "0x" and len(code) > 2)
    state["address_meta"][addr] = is_ctr
    return is_ctr


def get_block_timestamp(state: Dict[str, Any], block_number: int) -> int:
    key = str(block_number)
    if key in state["block_cache"]:
        return int(state["block_cache"][key])

    blk = rpc_call("eth_getBlockByNumber", [hex(block_number), False])
    ts = int(blk["timestamp"], 16)
    state["block_cache"][key] = ts
    return ts


def get_erc20_balance(token_address: str, wallet_address: str, decimals: int = 18) -> float:
    data = "0x70a08231" + wallet_address.lower().replace("0x", "").zfill(64)
    res = rpc_call("eth_call", [{"to": token_address.lower(), "data": data}, "latest"])
    if not res or res == "0x":
        return 0.0
    raw_val = int(res, 16)
    return raw_val / (10 ** decimals)


def fetch_transfers_blockscout_v2(
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
) -> List[Dict[str, Any]]:
    """
    Scarica i trasferimenti ERC-20 tramite API REST v2 di Blockscout Arbitrum.
    Ritorna i risultati dal piu recente al piu vecchio, interrompendo appena scende sotto start_block.
    """
    base_url = (
        "https://arbitrum.blockscout.com/api/v2/addresses/"
        + wallet_address.lower()
        + "/token-transfers"
    )
    query_params: Dict[str, Any] = {
        "type": "ERC-20",
        "token": token_address.lower(),
    }

    normalized: List[Dict[str, Any]] = []
    tx_counter: Dict[str, int] = {}
    page_num = 0

    while True:
        page_num += 1
        resp = requests.get(base_url, params=query_params, headers=BROWSER_HEADERS, timeout=20)
        if resp.status_code != 200:
            raise RuntimeError("HTTP " + str(resp.status_code) + " da Blockscout v2")

        data = resp.json()
        items = data.get("items")
        if not isinstance(items, list):
            raise RuntimeError("Formato items non valido da Blockscout v2")

        reached_older = False
        for item in items:
            blk = parse_int(item.get("block_number"), 0)
            if blk < start_block:
                reached_older = True
                break
            if blk > end_block:
                continue

            txh = str(item.get("tx_hash", "")).lower()
            if not txh:
                continue

            raw_lidx = item.get("log_index")
            if raw_lidx is not None and str(raw_lidx) != "":
                lidx = parse_int(raw_lidx)
            else:
                lidx = tx_counter.get(txh, 0)
                tx_counter[txh] = lidx + 1

            ts_raw = item.get("timestamp", "")
            ts = 0
            if isinstance(ts_raw, str) and "T" in ts_raw:
                ts = int(datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).timestamp())
            else:
                ts = parse_int(ts_raw, 0)

            from_obj = item.get("from") or {}
            to_obj = item.get("to") or {}
            total_obj = item.get("total") or {}

            normalized.append(
                {
                    "tx_hash": txh,
                    "log_index": lidx,
                    "block_number": blk,
                    "timestamp": ts,
                    "from_addr": str(from_obj.get("hash", "")).lower(),
                    "to_addr": str(to_obj.get("hash", "")).lower(),
                    "raw_value": parse_int(total_obj.get("value"), 0),
                }
            )

        log_msg("[INFO] Blockscout pagina " + str(page_num) + ": raccolti " + str(len(normalized)) + " movimenti...")
        next_page = data.get("next_page_params")
        if reached_older or not next_page:
            break

        query_params = {
            "type": "ERC-20",
            "token": token_address.lower(),
        }
        query_params.update(next_page)
        time.sleep(0.15)

    normalized.reverse()
    return normalized


def fetch_transfers_from_indexer(
    base_url: str,
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
    api_key: str = "",
) -> List[Dict[str, Any]]:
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

        resp = requests.get(base_url, params=req_params, headers=BROWSER_HEADERS, timeout=20)
        if resp.status_code != 200:
            raise RuntimeError("HTTP " + str(resp.status_code) + " da " + base_url)

        data = resp.json()
        status = str(data.get("status", ""))
        message = str(data.get("message", ""))
        result = data.get("result")

        if status == "0":
            msg_lower = (message + " " + str(result)).lower()
            if "no transactions found" in msg_lower or "no token transfers found" in msg_lower:
                return normalized
            raise RuntimeError("Indexer error (" + base_url + "): " + message)

        if not isinstance(result, list):
            raise RuntimeError("Risposta non valida da " + base_url)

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
        time.sleep(0.2)

    return normalized


def fetch_transfers_rpc_logs(
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
) -> List[Dict[str, Any]]:
    """
    Paracadute diretto su RPC Arbitrum tramite eth_getLogs
    filtrato per contratto WINR e indirizzo wallet.
    """
    padded_w = pad_topic_address(wallet_address)
    topic_filters = [
        [TRANSFER_TOPIC, None, padded_w],  # Entrate
        [TRANSFER_TOPIC, padded_w, None],  # Uscite
    ]

    dedup: Dict[Tuple[str, int], Dict[str, Any]] = {}
    rpc_candidates = ["https://arb1.arbitrum.io/rpc", "https://arbitrum-one-rpc.publicnode.com"]

    for idx_dir, topics in enumerate(topic_filters):
        direction_name = "entrate" if idx_dir == 0 else "uscite"
        current = start_block
        chunk = 15000000

        while current <= end_block:
            end = min(current + chunk - 1, end_block)
            filter_obj = {
                "address": token_address.lower(),
                "fromBlock": hex(current),
                "toBlock": hex(end),
                "topics": topics,
            }

            logs = None
            last_err = None
            for rpc_url in rpc_candidates:
                try:
                    payload = {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "eth_getLogs",
                        "params": [filter_obj],
                    }
                    resp = requests.post(rpc_url, json=payload, headers=BROWSER_HEADERS, timeout=15)
                    if resp.status_code == 200:
                        res_json = resp.json()
                        if "result" in res_json and isinstance(res_json["result"], list):
                            logs = res_json["result"]
                            break
                        last_err = str(res_json.get("error"))
                except Exception as exc:
                    last_err = str(exc)

            if logs is None:
                if chunk > 1000000:
                    chunk = max(1000000, chunk // 3)
                    continue
                raise RuntimeError("eth_getLogs RPC fallito (" + direction_name + "): " + str(last_err))

            for lg in logs:
                lg_topics = lg.get("topics", [])
                if len(lg_topics) < 3:
                    continue
                txh = lg["transactionHash"].lower()
                lidx = parse_int(lg["logIndex"])
                dedup[(txh, lidx)] = {
                    "tx_hash": txh,
                    "log_index": lidx,
                    "block_number": parse_int(lg["blockNumber"]),
                    "timestamp": parse_int(lg.get("blockTimestamp"), 0),
                    "from_addr": unpad_topic_address(lg_topics[1]),
                    "to_addr": unpad_topic_address(lg_topics[2]),
                    "raw_value": parse_int(lg.get("data", "0x0")),
                }

            current = end + 1
            time.sleep(0.1)

    return sorted(dedup.values(), key=lambda x: (x["block_number"], x["log_index"]))


def fetch_wallet_transfers(
    token_address: str,
    wallet_address: str,
    start_block: int,
    end_block: int,
) -> List[Dict[str, Any]]:
    api_key = (
        os.environ.get("ETHERSCAN_API_KEY", "").strip()
        or str(PARAMS.get("ETHERSCAN_API_KEY", "")).strip()
    )
    if api_key:
        try:
            events = fetch_transfers_from_indexer(
                "https://api.etherscan.io/v2/api?chainid=42161",
                token_address,
                wallet_address,
                start_block,
                end_block,
                api_key,
            )
            log_msg("[OK] Scaricati " + str(len(events)) + " movimenti da Etherscan V2")
            return events
        except Exception as exc:
            log_msg("[WARN] Etherscan V2 fallito: " + str(exc))

    # 1. Tentativo primario: Blockscout REST API v2
    try:
        events = fetch_transfers_blockscout_v2(
            token_address, wallet_address, start_block, end_block
        )
        log_msg("[OK] Scaricati " + str(len(events)) + " movimenti totali da Blockscout v2")
        return events
    except Exception as exc:
        log_msg("[WARN] Blockscout v2 non riuscito: " + str(exc))

    # 2. Tentativo secondario: Indexer compatibili Etherscan con User-Agent browser
    for idx_url in PARAMS.get("INDEXER_APIS", []):
        try:
            events = fetch_transfers_from_indexer(
                idx_url, token_address, wallet_address, start_block, end_block, ""
            )
            log_msg("[OK] Scaricati " + str(len(events)) + " movimenti da " + idx_url)
            return events
        except Exception as exc:
            log_msg("[WARN] Indexer " + idx_url + " fallito: " + str(exc))

    # 3. Paracadute finale: eth_getLogs diretto sul sequencer Arbitrum
    log_msg("[INFO] Uso fallback diretto RPC eth_getLogs su Arbitrum...")
    events = fetch_transfers_rpc_logs(token_address, wallet_address, start_block, end_block)
    log_msg("[OK] Scaricati " + str(len(events)) + " movimenti da RPC Arbitrum")
    return events


def fetch_batch_historical_prices(state: Dict[str, Any], timestamps: List[int]) -> None:
    """
    Recupera i prezzi storici WINR in batch da DefiLlama (50 timestamp per richiesta)
    e li salva nella cache dello stato.
    """
    missing = sorted(set((int(t) // 300) * 300 for t in timestamps if int(t) > 0 and str((int(t) // 300) * 300) not in state["price_cache"]))
    if not missing:
        return

    coin_key = PARAMS["DEFILLAMA_CHAIN_PREFIX"] + ":" + PARAMS["TOKEN_ADDRESS"]
    log_msg("[INFO] Recupero prezzi storici in batch per " + str(len(missing)) + " fasce orarie...")

    chunk_size = 50
    for i in range(0, len(missing), chunk_size):
        batch = missing[i : i + chunk_size]
        coins_param = json.dumps({coin_key: batch})
        url = "https://coins.llama.fi/batchHistorical"
        try:
            resp = requests.get(
                url,
                params={"coins": coins_param, "searchWidth": 7200},
                headers=BROWSER_HEADERS,
                timeout=20,
            )
            if resp.status_code == 200:
                coins_data = resp.json().get("coins", {})
                prices_list = []
                for k, v in coins_data.items():
                    if k.lower() == coin_key.lower():
                        prices_list = v.get("prices", [])
                        break

                for req_ts in batch:
                    best_price = 0.0
                    best_diff = 999999999
                    for p_item in prices_list:
                        pts = int(p_item.get("timestamp", 0))
                        diff = abs(pts - req_ts)
                        if diff < best_diff:
                            best_diff = diff
                            best_price = float(p_item.get("price", 0.0))
                    state["price_cache"][str(req_ts)] = best_price if best_diff <= 14400 else 0.0
            else:
                for req_ts in batch:
                    state["price_cache"][str(req_ts)] = 0.0
        except Exception as exc:
            log_msg("[WARN] Batch prezzi storici non riuscito: " + str(exc))
            for req_ts in batch:
                state["price_cache"][str(req_ts)] = 0.0
        time.sleep(0.2)


def get_cached_historical_price(state: Dict[str, Any], timestamp: int) -> float:
    bucket = str((int(timestamp) // 300) * 300)
    return float(state["price_cache"].get(bucket, 0.0))


def inspect_tx_swap_flows(tx_hash: str, wallet_addr: str) -> Tuple[str, float, float, int]:
    """
    Analizza la ricevuta della transazione per rilevare flussi di stablecoin,
    WETH/ETH o altri token ERC-20 scambiati su DEX.
    """
    w_addr = wallet_addr.lower()
    token_winr = PARAMS["TOKEN_ADDRESS"].lower()
    stable_out = 0.0
    stable_in = 0.0
    other_token_swap = 0

    try:
        receipt = rpc_call("eth_getTransactionReceipt", [tx_hash], retries=2)
        if not receipt:
            return tx_hash, 0.0, 0.0, 0

        for log in receipt.get("logs", []):
            topics = log.get("topics", [])
            if len(topics) >= 3 and topics[0].lower() == TRANSFER_TOPIC:
                raw_data = log.get("data", "0x0")
                if not raw_data or raw_data == "0x":
                    continue
                token_ctr = log.get("address", "").lower()
                src = unpad_topic_address(topics[1])
                dst = unpad_topic_address(topics[2])
                raw_val = int(raw_data, 16)

                if token_ctr in STABLECOINS_ARBITRUM:
                    dec = STABLECOINS_ARBITRUM[token_ctr]
                    usd_amt = raw_val / (10 ** dec)
                    if src == w_addr:
                        stable_out += usd_amt
                    elif dst == w_addr:
                        stable_in += usd_amt
                elif token_ctr == WETH_ARBITRUM:
                    if src == w_addr or dst == w_addr:
                        other_token_swap = 1
                elif token_ctr != token_winr and raw_val > 0:
                    if src == w_addr or dst == w_addr:
                        other_token_swap = 1

        # Controlla native ETH solo se il wallet stesso ha inviato la tx e non ci sono altri token
        tx_from = str(receipt.get("from", "")).lower()
        if stable_out == 0.0 and stable_in == 0.0 and other_token_swap == 0 and tx_from == w_addr:
            tx_obj = rpc_call("eth_getTransactionByHash", [tx_hash], retries=2)
            if tx_obj:
                val_wei = int(tx_obj.get("value", "0x0"), 16)
                if val_wei > 0:
                    other_token_swap = 1

    except Exception as exc:
        log_msg("[WARN] Receipt non ispezionabile per " + tx_hash + ": " + str(exc))

    return tx_hash, stable_out, stable_in, other_token_swap


def get_market_data() -> Dict[str, Any]:
    price_usd = 0.0
    price_eur = 0.0
    change_24h = 0.0
    circulating_supply = float(PARAMS["FALLBACK_CIRCULATING_SUPPLY"])
    source = "Fallback"

    # 1. CoinGecko
    try:
        cg_url = (
            "https://api.coingecko.com/api/v3/coins/"
            + PARAMS["COINGECKO_COIN_ID"]
            + "?localization=false&tickers=false&market_data=true"
            + "&community_data=false&developer_data=false&sparkline=false"
        )
        resp = requests.get(cg_url, headers=BROWSER_HEADERS, timeout=15)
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
        log_msg("[WARN] CoinGecko non raggiungibile: " + str(exc))

    # 2. DefiLlama fallback
    if source != "CoinGecko":
        try:
            coin_key = PARAMS["DEFILLAMA_CHAIN_PREFIX"] + ":" + PARAMS["TOKEN_ADDRESS"]
            dl_url = "https://coins.llama.fi/prices/current/" + coin_key
            resp = requests.get(dl_url, headers=BROWSER_HEADERS, timeout=15)
            if resp.status_code == 200:
                coins = resp.json().get("coins", {})
                for k, v in coins.items():
                    if k.lower() == coin_key.lower() and "price" in v:
                        price_usd = float(v["price"])
                        price_eur = price_usd * 0.92
                        source = "DefiLlama"
        except Exception as exc:
            log_msg("[WARN] DefiLlama non raggiungibile: " + str(exc))

    return {
        "price_usd": price_usd,
        "price_eur": price_eur,
        "change_24h": change_24h,
        "circulating_supply": circulating_supply,
        "source": source,
    }


def build_dashboard_payload(
    state: Dict[str, Any],
    market: Dict[str, Any],
    latest_block: int,
) -> Dict[str, Any]:
    active_wallets = state["wallets"]
    active_set = set(active_wallets.keys())

    all_txs = sorted(
        state["transactions"].values(),
        key=lambda x: (int(x["block_number"]), int(x["log_index"])),
    )

    staked_by_contract: Dict[str, float] = {}
    external_eoa_recipients: Dict[str, float] = {}

    total_bought_winr = 0.0
    total_bought_usd = 0.0
    total_sold_winr = 0.0
    total_sold_usd = 0.0
    total_rewards_winr = 0.0
    total_external_in_winr = 0.0
    total_external_out_winr = 0.0

    avg_cost_usd = 0.0
    tracked_inventory_for_cost = 0.0
    realized_pnl_usd = 0.0

    classified_txs: List[Dict[str, Any]] = []
    running_cluster_winr = 0.0

    for r in all_txs:
        src = r["from_addr"].lower()
        dst = r["to_addr"].lower()
        src_in = src in active_set
        dst_in = dst in active_set

        if not src_in and not dst_in:
            continue

        amt = float(r["amount_winr"])
        hist_p = float(r["price_usd"])
        s_out = float(r["stablecoin_usd_out"])
        s_in = float(r["stablecoin_usd_in"])
        eth_swp = int(r["eth_or_other_swap"])
        src_ctr = bool(r["from_is_contract"])
        dst_ctr = bool(r["to_is_contract"])
        ts = int(r["timestamp"])
        dt_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")

        op_type = "ALTRO"
        usd_val = 0.0
        exec_price = hist_p
        delta_cluster = 0.0

        # 1. Trasferimento interno tra wallet nel cluster
        if src_in and dst_in:
            op_type = "TRASFERIMENTO INTERNO"
            usd_val = amt * hist_p
            delta_cluster = 0.0

        # 2. Entrata nel cluster
        elif dst_in and not src_in:
            if s_out > 0 or eth_swp == 1:
                op_type = "ACQUISTO"
                usd_val = s_out if s_out > 0 else (amt * hist_p)
                exec_price = (usd_val / amt) if amt > 0 else hist_p
                total_bought_winr += amt
                total_bought_usd += usd_val

                new_total_qty = tracked_inventory_for_cost + amt
                if new_total_qty > 0:
                    avg_cost_usd = (
                        (tracked_inventory_for_cost * avg_cost_usd) + usd_val
                    ) / new_total_qty
                tracked_inventory_for_cost = new_total_qty
                delta_cluster = amt

            elif src_ctr:
                prev_staked = staked_by_contract.get(src, 0.0)
                if prev_staked > 0:
                    if amt <= prev_staked * 1.001:
                        op_type = "UNSTAKE"
                        staked_by_contract[src] = max(0.0, prev_staked - amt)
                        usd_val = amt * hist_p
                        delta_cluster = 0.0
                    else:
                        op_type = "UNSTAKE + REWARD"
                        reward_part = max(0.0, amt - prev_staked)
                        staked_by_contract[src] = 0.0
                        total_rewards_winr += reward_part
                        tracked_inventory_for_cost += reward_part
                        usd_val = amt * hist_p
                        delta_cluster = reward_part
                else:
                    op_type = "REWARD STAKING"
                    total_rewards_winr += amt
                    tracked_inventory_for_cost += amt
                    usd_val = amt * hist_p
                    delta_cluster = amt
            else:
                op_type = "ENTRATA DA ESTERNO"
                total_external_in_winr += amt
                usd_val = amt * hist_p
                tracked_inventory_for_cost += amt
                delta_cluster = amt

        # 3. Uscita dal cluster
        elif src_in and not dst_in:
            if s_in > 0 or eth_swp == 1:
                op_type = "VENDITA"
                usd_val = s_in if s_in > 0 else (amt * hist_p)
                exec_price = (usd_val / amt) if amt > 0 else hist_p
                total_sold_winr += amt
                total_sold_usd += usd_val

                if avg_cost_usd > 0:
                    realized_pnl_usd += (exec_price - avg_cost_usd) * amt
                tracked_inventory_for_cost = max(0.0, tracked_inventory_for_cost - amt)
                delta_cluster = -amt

            elif dst_ctr:
                op_type = "STAKING IN"
                staked_by_contract[dst] = staked_by_contract.get(dst, 0.0) + amt
                usd_val = amt * hist_p
                delta_cluster = 0.0
            else:
                op_type = "INVIO A ESTERNO"
                total_external_out_winr += amt
                usd_val = amt * hist_p
                external_eoa_recipients[dst] = external_eoa_recipients.get(dst, 0.0) + amt
                tracked_inventory_for_cost = max(0.0, tracked_inventory_for_cost - amt)
                delta_cluster = -amt

        running_cluster_winr = max(0.0, running_cluster_winr + delta_cluster)

        src_label = active_wallets[src]["label"] if src in active_wallets else src
        dst_label = active_wallets[dst]["label"] if dst in active_wallets else dst

        classified_txs.append(
            {
                "date_utc": dt_str,
                "timestamp": ts,
                "type": op_type,
                "amount_winr": amt,
                "exec_price_usd": exec_price,
                "usd_value": usd_val,
                "from_label": src_label,
                "to_label": dst_label,
                "from_raw": src,
                "to_raw": dst,
                "cumulative_winr": running_cluster_winr,
                "tx_hash": r["tx_hash"],
            }
        )

    live_liquid_winr = sum(float(w["live_balance_winr"]) for w in active_wallets.values())
    total_staked_winr = sum(staked_by_contract.values())
    total_accumulated_winr = live_liquid_winr + total_staked_winr

    price_usd = float(market.get("price_usd", 0.0))
    price_eur = float(market.get("price_eur", 0.0))
    circulating_supply = float(market.get("circulating_supply", PARAMS["FALLBACK_CIRCULATING_SUPPLY"]))

    pmc_buy_usd = (total_bought_usd / total_bought_winr) if total_bought_winr > 0 else 0.0
    effective_acquired = total_bought_winr + total_rewards_winr
    pmc_diluted_usd = (total_bought_usd / effective_acquired) if effective_acquired > 0 else 0.0

    net_capital_exposed = max(0.0, total_bought_usd - total_sold_usd)
    pmc_breakeven_usd = (
        (net_capital_exposed / total_accumulated_winr) if total_accumulated_winr > 0 else 0.0
    )

    current_value_usd = total_accumulated_winr * price_usd
    current_value_eur = total_accumulated_winr * price_eur
    cost_basis_remaining = total_accumulated_winr * (
        pmc_diluted_usd if pmc_diluted_usd > 0 else pmc_buy_usd
    )
    unrealized_pnl_usd = current_value_usd - cost_basis_remaining
    unrealized_pnl_pct = (
        ((price_usd - pmc_buy_usd) / pmc_buy_usd) * 100.0 if pmc_buy_usd > 0 else 0.0
    )
    circulating_pct = (
        (total_accumulated_winr / circulating_supply) * 100.0 if circulating_supply > 0 else 0.0
    )

    discovered_wallets = []
    for cand_addr, sent_qty in sorted(
        external_eoa_recipients.items(), key=lambda x: x[1], reverse=True
    )[:15]:
        try:
            cand_bal = get_erc20_balance(
                PARAMS["TOKEN_ADDRESS"], cand_addr, int(PARAMS["TOKEN_DECIMALS"])
            )
        except Exception:
            cand_bal = 0.0
        discovered_wallets.append(
            {
                "address": cand_addr,
                "received_winr": sent_qty,
                "live_balance_winr": cand_bal,
            }
        )

    staking_contracts_list = [
        {"contract": ctr, "staked_winr": qty, "usd_value": qty * price_usd}
        for ctr, qty in staked_by_contract.items()
        if qty > 0
    ]

    wallets_list = [
        {
            "address": w["address"],
            "label": w["label"],
            "live_balance_winr": float(w["live_balance_winr"]),
            "usd_value": float(w["live_balance_winr"]) * price_usd,
            "last_synced_block": int(w["last_synced_block"]),
        }
        for w in active_wallets.values()
    ]

    return {
        "project_name": PARAMS["PROJECT_NAME"],
        "token_address": PARAMS["TOKEN_ADDRESS"],
        "token_symbol": PARAMS["TOKEN_SYMBOL"],
        "sync_interval_hours": PARAMS["SYNC_INTERVAL_HOURS"],
        "last_sync_utc": datetime.now(timezone.utc).isoformat(),
        "latest_block": latest_block,
        "market": market,
        "metrics": {
            "total_accumulated_winr": total_accumulated_winr,
            "live_liquid_winr": live_liquid_winr,
            "total_staked_winr": total_staked_winr,
            "circulating_pct": circulating_pct,
            "current_value_usd": current_value_usd,
            "current_value_eur": current_value_eur,
            "pmc_buy_usd": pmc_buy_usd,
            "pmc_diluted_usd": pmc_diluted_usd,
            "pmc_breakeven_usd": pmc_breakeven_usd,
            "total_bought_winr": total_bought_winr,
            "total_bought_usd": total_bought_usd,
            "total_sold_winr": total_sold_winr,
            "total_sold_usd": total_sold_usd,
            "total_rewards_winr": total_rewards_winr,
            "unrealized_pnl_usd": unrealized_pnl_usd,
            "unrealized_pnl_pct": unrealized_pnl_pct,
            "realized_pnl_usd": realized_pnl_usd,
        },
        "wallets": wallets_list,
        "staking_contracts": staking_contracts_list,
        "discovered_wallets": discovered_wallets,
        "transactions": classified_txs,
    }


def main() -> None:
    state = load_state()
    latest_block = get_latest_block()
    token_addr = PARAMS["TOKEN_ADDRESS"].lower()
    decimals = int(PARAMS["TOKEN_DECIMALS"])

    new_count = 0

    for w_addr, w_info in state["wallets"].items():
        start_blk = int(w_info["last_synced_block"]) + 1
        if start_blk <= latest_block:
            log_msg(
                "[INFO] Scansione "
                + w_info["label"]
                + " ("
                + w_addr[:10]
                + "...) blocchi "
                + str(start_blk)
                + " -> "
                + str(latest_block)
            )
            events = fetch_wallet_transfers(token_addr, w_addr, start_blk, latest_block)

            # Filtra solo gli eventi non ancora indicizzati
            pending_events = []
            for ev in events:
                tx_key = ev["tx_hash"] + ":" + str(ev["log_index"])
                if tx_key in state["transactions"]:
                    continue
                amount_winr = ev["raw_value"] / (10 ** decimals)
                if amount_winr <= 0:
                    continue
                pending_events.append((tx_key, ev, amount_winr))

            log_msg("[INFO] Nuovi eventi da elaborare: " + str(len(pending_events)))

            if pending_events:
                # 1. Risolvi timestamp mancanti e verifica contratti (indirizzi unici)
                unique_addrs = set()
                timestamps_needed = []
                for _, ev, _ in pending_events:
                    unique_addrs.add(ev["from_addr"].lower())
                    unique_addrs.add(ev["to_addr"].lower())
                    if int(ev["timestamp"]) <= 0:
                        ev["timestamp"] = get_block_timestamp(state, int(ev["block_number"]))
                    timestamps_needed.append(int(ev["timestamp"]))

                for addr in unique_addrs:
                    is_contract_address(state, addr)

                # 2. Recupera prezzi storici in batch (50 timestamp per chiamata)
                fetch_batch_historical_prices(state, timestamps_needed)

                # 3. Ispeziona ricevute swap in parallelo (3 worker per evitare rate-limit RPC)
                tx_tasks: Dict[str, str] = {}
                for _, ev, _ in pending_events:
                    txh = ev["tx_hash"]
                    if txh not in tx_tasks:
                        dst = ev["to_addr"].lower()
                        src = ev["from_addr"].lower()
                        tx_tasks[txh] = dst if dst == w_addr else src

                flows_map: Dict[str, Tuple[float, float, int]] = {}
                total_tx_tasks = len(tx_tasks)
                log_msg("[INFO] Analisi ricevute DEX per " + str(total_tx_tasks) + " transazioni uniche...")

                with ThreadPoolExecutor(max_workers=3) as executor:
                    futures = [
                        executor.submit(inspect_tx_swap_flows, txh, ref_w)
                        for txh, ref_w in tx_tasks.items()
                    ]
                    done_tasks = 0
                    for fut in as_completed(futures):
                        txh_res, s_out, s_in, eth_swp = fut.result()
                        flows_map[txh_res] = (s_out, s_in, eth_swp)
                        done_tasks += 1
                        if done_tasks % 50 == 0 or done_tasks == total_tx_tasks:
                            log_msg("[INFO] Ricevute analizzate: " + str(done_tasks) + "/" + str(total_tx_tasks))

                # 4. Registra tutti gli eventi nello stato
                for tx_key, ev, amount_winr in pending_events:
                    blk_num = int(ev["block_number"])
                    ts = int(ev["timestamp"])
                    src = ev["from_addr"].lower()
                    dst = ev["to_addr"].lower()

                    src_is_ctr = is_contract_address(state, src)
                    dst_is_ctr = is_contract_address(state, dst)
                    s_out, s_in, eth_swp = flows_map.get(ev["tx_hash"], (0.0, 0.0, 0))

                    hist_price = get_cached_historical_price(state, ts)
                    if hist_price == 0.0:
                        if s_out > 0:
                            hist_price = s_out / amount_winr
                        elif s_in > 0:
                            hist_price = s_in / amount_winr

                    state["transactions"][tx_key] = {
                        "tx_hash": ev["tx_hash"],
                        "log_index": int(ev["log_index"]),
                        "block_number": blk_num,
                        "timestamp": ts,
                        "from_addr": src,
                        "to_addr": dst,
                        "from_is_contract": src_is_ctr,
                        "to_is_contract": dst_is_ctr,
                        "amount_winr": amount_winr,
                        "price_usd": hist_price,
                        "stablecoin_usd_out": s_out,
                        "stablecoin_usd_in": s_in,
                        "eth_or_other_swap": eth_swp,
                    }
                    new_count += 1

        live_bal = get_erc20_balance(token_addr, w_addr, decimals)
        w_info["live_balance_winr"] = live_bal
        w_info["last_synced_block"] = latest_block

    log_msg("[INFO] Recupero prezzo live e metriche di mercato...")
    market = get_market_data()
    dashboard_data = build_dashboard_payload(state, market, latest_block)

    save_state(state)
    os.makedirs(os.path.dirname(PARAMS["OUTPUT_JSON"]), exist_ok=True)
    with open(PARAMS["OUTPUT_JSON"], "w", encoding="utf-8") as f:
        json.dump(dashboard_data, f, indent=2)

    log_msg("[DONE] Sincronizzazione completata. Nuovi eventi indicizzati: " + str(new_count))


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        log_msg("[ERROR] " + str(err))
        sys.exit(1)
