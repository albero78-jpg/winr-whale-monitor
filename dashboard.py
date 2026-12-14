import time
import sqlite3
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Tuple, Any
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from winr_tracker import (
    PARAMS,
    DB_PATH,
    init_db,
    run_sync,
    get_market_data,
    get_erc20_balance,
    add_wallet_to_db,
    remove_wallet_from_db,
    is_sync_running,
)

st.set_page_config(
    page_title=PARAMS["PROJECT_NAME"],
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Stile compatto per KPI card pulite
st.markdown(
    """
    <style>
    div[data-testid="stMetric"] {
        background-color: rgba(28, 33, 48, 0.65);
        border: 1px solid rgba(255, 255, 255, 0.08);
        padding: 14px 16px;
        border-radius: 10px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def format_num(val: float, decimals: int = 2) -> str:
    return f"{val:,.{decimals}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def format_price(val: float) -> str:
    if val == 0:
        return "$0,0000"
    if val < 0.01:
        return f"${val:.6f}".replace(".", ",")
    return f"${val:.4f}".replace(".", ",")


def compute_portfolio_analytics(
    conn: sqlite3.Connection,
    active_wallets: Dict[str, str],
    live_liquid_winr: float,
    price_usd: float,
    circulating_supply: float,
) -> Dict[str, Any]:
    rows = conn.execute(
        """
        SELECT * FROM transactions
        ORDER BY block_number ASC, log_index ASC
        """
    ).fetchall()

    active_set = set(active_wallets.keys())
    staked_by_contract: Dict[str, float] = {}
    external_eoa_recipients: Dict[str, float] = {}

    total_bought_winr = 0.0
    total_bought_usd = 0.0
    total_sold_winr = 0.0
    total_sold_usd = 0.0
    total_rewards_winr = 0.0
    total_external_in_winr = 0.0
    total_external_out_winr = 0.0

    # Stato per calcolo costo medio ponderato progressivo e PnL realizzato
    avg_cost_usd = 0.0
    tracked_inventory_for_cost = 0.0
    realized_pnl_usd = 0.0

    classified_rows: List[Dict[str, Any]] = []
    running_cluster_winr = 0.0

    for r in rows:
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
        src_ctr = int(r["from_is_contract"]) == 1
        dst_ctr = int(r["to_is_contract"]) == 1
        ts = int(r["timestamp"])
        dt_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")

        op_type = "ALTRO"
        usd_val = 0.0
        exec_price = hist_p
        delta_cluster = 0.0

        # 1. Trasferimento interno tra wallet monitorati
        if src_in and dst_in:
            op_type = "TRASFERIMENTO INTERNO"
            usd_val = amt * hist_p
            delta_cluster = 0.0

        # 2. Entrata nel cluster monitorato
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
                        # I token erano gia del cluster in staking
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
                op_type = "ENTRATA DA WALLET ESTERNO"
                total_external_in_winr += amt
                usd_val = amt * hist_p
                # Mantiene il costo medio corrente sulle unita trasferite da altro wallet
                tracked_inventory_for_cost += amt
                delta_cluster = amt

        # 3. Uscita dal cluster monitorato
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
                # Resta di proprieta del cluster ma bloccato in staking
                delta_cluster = 0.0
            else:
                op_type = "INVIO A WALLET ESTERNO"
                total_external_out_winr += amt
                usd_val = amt * hist_p
                external_eoa_recipients[dst] = external_eoa_recipients.get(dst, 0.0) + amt
                tracked_inventory_for_cost = max(0.0, tracked_inventory_for_cost - amt)
                delta_cluster = -amt

        running_cluster_winr = max(0.0, running_cluster_winr + delta_cluster)

        classified_rows.append(
            {
                "Data (UTC)": dt_str,
                "timestamp": ts,
                "Tipo": op_type,
                "Quantita WINR": amt,
                "Prezzo Esec. ($)": exec_price,
                "Controvalore ($)": usd_val,
                "Da": active_wallets.get(src, src),
                "A": active_wallets.get(dst, dst),
                "from_raw": src,
                "to_raw": dst,
                "Saldo Cumulativo WINR": running_cluster_winr,
                "Tx Hash": r["tx_hash"],
                "Arbiscan": f"https://arbiscan.io/tx/{r['tx_hash']}",
            }
        )

    total_staked_winr = sum(staked_by_contract.values())
    total_accumulated_winr = live_liquid_winr + total_staked_winr

    # PMC di acquisto (media ponderata degli acquisti DEX)
    pmc_buy_usd = (total_bought_usd / total_bought_winr) if total_bought_winr > 0 else 0.0

    # PMC diluito (include anche reward staking a costo zero)
    effective_acquired = total_bought_winr + total_rewards_winr
    pmc_diluted_usd = (total_bought_usd / effective_acquired) if effective_acquired > 0 else 0.0

    # PMC netto break-even (capitale netto ancora esposto / token attuali)
    net_capital_exposed = max(0.0, total_bought_usd - total_sold_usd)
    pmc_breakeven_usd = (
        (net_capital_exposed / total_accumulated_winr) if total_accumulated_winr > 0 else 0.0
    )

    current_value_usd = total_accumulated_winr * price_usd
    cost_basis_remaining_usd = total_accumulated_winr * (
        pmc_diluted_usd if pmc_diluted_usd > 0 else pmc_buy_usd
    )
    unrealized_pnl_usd = current_value_usd - cost_basis_remaining_usd
    unrealized_pnl_pct = (
        ((price_usd - pmc_buy_usd) / pmc_buy_usd) * 100.0 if pmc_buy_usd > 0 else 0.0
    )

    circulating_pct = (
        (total_accumulated_winr / circulating_supply) * 100.0 if circulating_supply > 0 else 0.0
    )

    return {
        "total_accumulated_winr": total_accumulated_winr,
        "live_liquid_winr": live_liquid_winr,
        "total_staked_winr": total_staked_winr,
        "staked_by_contract": staked_by_contract,
        "circulating_pct": circulating_pct,
        "current_value_usd": current_value_usd,
        "total_bought_winr": total_bought_winr,
        "total_bought_usd": total_bought_usd,
        "total_sold_winr": total_sold_winr,
        "total_sold_usd": total_sold_usd,
        "total_rewards_winr": total_rewards_winr,
        "total_external_in_winr": total_external_in_winr,
        "total_external_out_winr": total_external_out_winr,
        "pmc_buy_usd": pmc_buy_usd,
        "pmc_diluted_usd": pmc_diluted_usd,
        "pmc_breakeven_usd": pmc_breakeven_usd,
        "unrealized_pnl_usd": unrealized_pnl_usd,
        "unrealized_pnl_pct": unrealized_pnl_pct,
        "realized_pnl_usd": realized_pnl_usd,
        "external_eoa_recipients": external_eoa_recipients,
        "transactions_df": pd.DataFrame(classified_rows),
    }


def main() -> None:
    init_db()
    conn = get_conn()

    # Legge stato sistema e wallet attivi
    state_rows = conn.execute("SELECT key, value FROM system_state").fetchall()
    state = {r["key"]: r["value"] for r in state_rows}

    wallets_rows = conn.execute(
        "SELECT * FROM wallets WHERE is_active = 1 ORDER BY added_at ASC"
    ).fetchall()
    active_wallets = {r["address"].lower(): r["label"] for r in wallets_rows}
    live_liquid_winr = sum(float(r["live_balance_winr"]) for r in wallets_rows)

    # Se il DB e completamente vuoto al primissimo avvio, lancia subito una prima sync
    if "last_sync_utc" not in state and not is_sync_running():
        with st.spinner("Prima sincronizzazione on-chain su Arbitrum in corso..."):
            run_sync(force=True)
        st.rerun()

    market = get_market_data(force_refresh=False)
    price_usd = float(market.get("price_usd", 0.0))
    price_eur = float(market.get("price_eur", 0.0))
    change_24h = float(market.get("change_24h", 0.0))
    circulating_supply = float(
        market.get("circulating_supply", PARAMS["FALLBACK_CIRCULATING_SUPPLY"])
    )

    # Header e barra controllo sincronizzazione
    col_title, col_sync_info, col_btn = st.columns([3.2, 2.3, 1.3])
    with col_title:
        st.title(f"📊 {PARAMS['PROJECT_NAME']}")
        st.caption(
            f"Rete: Arbitrum One | Token: {PARAMS['TOKEN_SYMBOL']} (`{PARAMS['TOKEN_ADDRESS']}`) | "
            f"Wallet nel cluster: {len(wallets_rows)}"
        )

    with col_sync_info:
        last_sync_raw = state.get("last_sync_utc")
        if last_sync_raw:
            last_dt = datetime.fromisoformat(last_sync_raw)
            next_dt = last_dt + timedelta(hours=float(PARAMS["SYNC_INTERVAL_HOURS"]))
            mins_ago = int((datetime.now(timezone.utc) - last_dt).total_seconds() // 60)
            if mins_ago < 60:
                ago_txt = f"{mins_ago} min fa"
            else:
                ago_txt = f"{mins_ago // 60}h {mins_ago % 60}m fa"
            st.info(
                f"**Ultimo monitoraggio:** {last_dt.strftime('%d/%m/%Y %H:%M')} UTC ({ago_txt})\n\n"
                f"**Prossimo auto-sync:** {next_dt.strftime('%d/%m/%Y %H:%M')} UTC (ogni {PARAMS['SYNC_INTERVAL_HOURS']}h)"
            )
        else:
            st.warning("Nessun monitoraggio completato.")

    with col_btn:
        st.write("")
        if st.button("🔄 Monitora adesso", use_container_width=True, type="primary"):
            with st.spinner("Scansione blocchi Arbitrum e prezzi in corso..."):
                res = run_sync(force=True)
            if res["status"] == "ok":
                st.toast(res["message"], icon="✅")
                time.sleep(0.5)
                st.rerun()
            else:
                st.error(res["message"])

    analytics = compute_portfolio_analytics(
        conn=conn,
        active_wallets=active_wallets,
        live_liquid_winr=live_liquid_winr,
        price_usd=price_usd,
        circulating_supply=circulating_supply,
    )

    st.divider()

    # RIGA KPI 1: Prezzo, Accumulo totale, Quota circolante, Valore attuale
    k1, k2, k3, k4 = st.columns(4)
    k1.metric(
        label=f"Prezzo attuale {PARAMS['TOKEN_SYMBOL']} ({market.get('source', 'API')})",
        value=f"{format_price(price_usd)}",
        delta=f"{change_24h:+.2f}% (24h) | €{price_eur:.5f}",
    )
    k2.metric(
        label="Totale WINR accumulati",
        value=f"{format_num(analytics['total_accumulated_winr'], 0)} WINR",
        delta=f"Liquido: {format_num(analytics['live_liquid_winr'], 0)} | Staking: {format_num(analytics['total_staked_winr'], 0)}",
        delta_color="off",
    )
    k3.metric(
        label="Percentuale del circolante",
        value=f"{analytics['circulating_pct']:.4f}%".replace(".", ","),
        delta=f"Su {format_num(circulating_supply, 0)} WINR circolanti",
        delta_color="off",
    )
    k4.metric(
        label="Controvalore posizione attuale",
        value=f"${format_num(analytics['current_value_usd'], 2)}",
        delta=f"€{format_num(analytics['current_value_usd'] * (price_eur / price_usd if price_usd > 0 else 0.92), 2)}",
        delta_color="off",
    )

    # RIGA KPI 2: PMC, Acquisti, Vendite
    m1, m2, m3, m4 = st.columns(4)
    pmc_diff_pct = analytics["unrealized_pnl_pct"]
    m1.metric(
        label="PMC di acquisto (Cost Basis)",
        value=format_price(analytics["pmc_buy_usd"]),
        delta=f"{pmc_diff_pct:+.2f}% vs prezzo attuale" if analytics["pmc_buy_usd"] > 0 else "N/D",
    )
    m2.metric(
        label="PMC netto / Break-even",
        value=format_price(analytics["pmc_breakeven_usd"]),
        delta=f"PMC diluito (con reward): {format_price(analytics['pmc_diluted_usd'])}",
        delta_color="off",
    )
    m3.metric(
        label="Totale acquisti",
        value=f"{format_num(analytics['total_bought_winr'], 0)} WINR",
        delta=f"Speso: ${format_num(analytics['total_bought_usd'], 2)}",
        delta_color="off",
    )
    m4.metric(
        label="Totale vendite",
        value=f"{format_num(analytics['total_sold_winr'], 0)} WINR",
        delta=f"Incassato: ${format_num(analytics['total_sold_usd'], 2)}",
        delta_color="off",
    )

    # RIGA KPI 3: Staking, Reward, PnL Non Realizzato e Realizzato
    s1, s2, s3, s4 = st.columns(4)
    tot_acc = analytics["total_accumulated_winr"]
    liq_pct = (analytics["live_liquid_winr"] / tot_acc * 100.0) if tot_acc > 0 else 0.0
    stk_pct = (analytics["total_staked_winr"] / tot_acc * 100.0) if tot_acc > 0 else 0.0

    s1.metric(
        label="WINR liquidi nei wallet",
        value=f"{format_num(analytics['live_liquid_winr'], 0)} WINR",
        delta=f"{liq_pct:.1f}% del portafoglio",
        delta_color="off",
    )
    s2.metric(
        label="WINR in staking (WINR Protocol)",
        value=f"{format_num(analytics['total_staked_winr'], 0)} WINR",
        delta=f"{stk_pct:.1f}% del portafoglio | Reward: {format_num(analytics['total_rewards_winr'], 0)}",
        delta_color="off",
    )
    s3.metric(
        label="PnL non realizzato (posizione attuale)",
        value=f"${analytics['unrealized_pnl_usd']:+,.2f}".replace(",", "X").replace(".", ",").replace("X", "."),
        delta=f"{analytics['unrealized_pnl_pct']:+.2f}%",
    )
    s4.metric(
        label="PnL realizzato (vendite chiuse)",
        value=f"${analytics['realized_pnl_usd']:+,.2f}".replace(",", "X").replace(".", ",").replace("X", "."),
        delta=f"Flussi esterni netti: {format_num(analytics['total_external_in_winr'] - analytics['total_external_out_winr'], 0)} WINR",
        delta_color="off",
    )

    st.divider()

    # TABS ANALITICHE
    tab_charts, tab_wallets, tab_discovery, tab_txs = st.tabs(
        [
            "📈 Grafici accumulo e PMC",
            "👛 Dettaglio wallet e staking",
            "🔍 Wallet collegati rilevati",
            "📜 Registro completo transazioni",
        ]
    )

    df_tx = analytics["transactions_df"]

    with tab_charts:
        if df_tx.empty:
            st.info("Nessuna transazione trovata per i wallet selezionati.")
        else:
            df_plot = df_tx.copy()
            df_plot["dt"] = pd.to_datetime(df_plot["timestamp"], unit="s", utc=True)

            c_left, c_right = st.columns(2)

            with c_left:
                st.subheader("Crescita accumulo WINR nel tempo")
                fig_acc = go.Figure()
                fig_acc.add_trace(
                    go.Scatter(
                        x=df_plot["dt"],
                        y=df_plot["Saldo Cumulativo WINR"],
                        mode="lines",
                        name="WINR Accumulati",
                        fill="tozeroy",
                        line=dict(color="#00d4aa", width=2.5),
                    )
                )
                fig_acc.update_layout(
                    height=380,
                    margin=dict(l=10, r=10, t=20, b=10),
                    xaxis_title="Data",
                    yaxis_title="WINR",
                    template="plotly_dark",
                )
                st.plotly_chart(fig_acc, use_container_width=True)

            with c_right:
                st.subheader("Prezzi di acquisto/vendita vs PMC")
                df_trades = df_plot[df_plot["Tipo"].isin(["ACQUISTO", "VENDITA"])].copy()
                if df_trades.empty:
                    st.info("Nessun acquisto o vendita DEX rilevato finora.")
                else:
                    fig_pmc = px.scatter(
                        df_trades,
                        x="dt",
                        y="Prezzo Esec. ($)",
                        color="Tipo",
                        size="Quantita WINR",
                        color_discrete_map={"ACQUISTO": "#00d4aa", "VENDITA": "#ff4b4b"},
                        hover_data=["Quantita WINR", "Controvalore ($)"],
                    )
                    if analytics["pmc_buy_usd"] > 0:
                        fig_pmc.add_hline(
                            y=analytics["pmc_buy_usd"],
                            line_dash="dash",
                            line_color="#ffa726",
                            annotation_text=f"PMC: {format_price(analytics['pmc_buy_usd'])}",
                        )
                    if price_usd > 0:
                        fig_pmc.add_hline(
                            y=price_usd,
                            line_dash="dot",
                            line_color="#29b6f6",
                            annotation_text=f"Attuale: {format_price(price_usd)}",
                        )
                    fig_pmc.update_layout(
                        height=380,
                        margin=dict(l=10, r=10, t=20, b=10),
                        xaxis_title="Data",
                        yaxis_title="Prezzo ($)",
                        template="plotly_dark",
                    )
                    st.plotly_chart(fig_pmc, use_container_width=True)

    with tab_wallets:
        w_col1, w_col2 = st.columns([1.4, 1.0])

        with w_col1:
            st.subheader("Wallet monitorati nel cluster")
            wallet_table = []
            for r in wallets_rows:
                addr = r["address"].lower()
                bal = float(r["live_balance_winr"])
                wallet_table.append(
                    {
                        "Etichetta": r["label"],
                        "Indirizzo": addr,
                        "WINR Liquidi": bal,
                        "Valore ($)": bal * price_usd,
                        "Ultimo blocco sync": int(r["last_synced_block"]),
                        "Arbiscan": f"https://arbiscan.io/address/{addr}",
                    }
                )
            st.dataframe(
                pd.DataFrame(wallet_table),
                use_container_width=True,
                hide_index=True,
                column_config={
                    "WINR Liquidi": st.column_config.NumberColumn(format="%.2f"),
                    "Valore ($)": st.column_config.NumberColumn(format="$%.2f"),
                    "Arbiscan": st.column_config.LinkColumn("Explorer", display_text="Apri"),
                },
            )

            st.subheader("Contratti di staking rilevati (WINR Protocol)")
            staked_dict = analytics["staked_by_contract"]
            if not staked_dict:
                st.info("Nessun deposito attivo su contratti di staking rilevato.")
            else:
                stk_rows = [
                    {
                        "Contratto Staking": ctr,
                        "WINR in Staking": qty,
                        "Valore ($)": qty * price_usd,
                        "Arbiscan": f"https://arbiscan.io/address/{ctr}",
                    }
                    for ctr, qty in staked_dict.items()
                    if qty > 0
                ]
                if stk_rows:
                    st.dataframe(
                        pd.DataFrame(stk_rows),
                        use_container_width=True,
                        hide_index=True,
                        column_config={
                            "WINR in Staking": st.column_config.NumberColumn(format="%.2f"),
                            "Valore ($)": st.column_config.NumberColumn(format="$%.2f"),
                            "Arbiscan": st.column_config.LinkColumn("Explorer", display_text="Apri"),
                        },
                    )
                else:
                    st.info("Saldo staking attualmente azzerato (tutti i token ritirati).")

        with w_col2:
            st.subheader("Distribuzione portafoglio")
            pie_labels = [f"{r['label']} (Liquido)" for r in wallets_rows if float(r["live_balance_winr"]) > 0]
            pie_values = [float(r["live_balance_winr"]) for r in wallets_rows if float(r["live_balance_winr"]) > 0]
            for ctr, qty in analytics["staked_by_contract"].items():
                if qty > 0:
                    pie_labels.append(f"Staking ({ctr[:8]}...)")
                    pie_values.append(qty)

            if pie_values:
                fig_pie = px.pie(
                    names=pie_labels,
                    values=pie_values,
                    hole=0.45,
                )
                fig_pie.update_layout(
                    height=350,
                    margin=dict(l=10, r=10, t=20, b=10),
                    template="plotly_dark",
                )
                st.plotly_chart(fig_pie, use_container_width=True)

            st.markdown("#### Aggiungi manualmente un wallet al cluster")
            with st.form("add_wallet_form", clear_on_submit=True):
                new_addr = st.text_input("Indirizzo Arbitrum (0x...)")
                new_label = st.text_input("Etichetta (es. Wallet Secondario / Staking)")
                submitted = st.form_submit_button("Aggiungi wallet")
                if submitted:
                    ok, msg = add_wallet_to_db(new_addr, new_label)
                    if ok:
                        st.success(msg + " Clicca su 'Monitora adesso' per scaricare il suo storico.")
                        time.sleep(0.8)
                        st.rerun()
                    else:
                        st.error(msg)

            if len(wallets_rows) > 1:
                st.markdown("#### Rimuovi wallet secondario")
                removable = {
                    f"{r['label']} ({r['address'][:10]}...)": r["address"]
                    for r in wallets_rows[1:]
                }
                sel_rem = st.selectbox("Seleziona wallet da scollegare", list(removable.keys()))
                if st.button("Scollega wallet selezionato"):
                    remove_wallet_from_db(removable[sel_rem])
                    st.rerun()

    with tab_discovery:
        st.subheader("Wallet esterni (EOA) che hanno ricevuto WINR dal cluster")
        st.caption(
            "Se l'investitore ha spostato WINR su un suo secondo wallet per fare staking o custodia, "
            "lo troverai qui sotto. Puoi controllare il saldo attuale e aggiungerlo al cluster con un clic."
        )
        candidates = analytics["external_eoa_recipients"]
        if not candidates:
            st.info("Nessun invio verso wallet esterni non monitorati rilevato finora.")
        else:
            for cand_addr, sent_qty in sorted(candidates.items(), key=lambda x: x[1], reverse=True):
                c1, c2, c3, c4 = st.columns([2.5, 1.5, 1.5, 1.3])
                c1.markdown(f"**`{cand_addr}`** ([Arbiscan](https://arbiscan.io/address/{cand_addr}))")
                c2.write(f"Ricevuti: **{format_num(sent_qty, 0)} WINR**")
                if c3.button("Verifica saldo live", key=f"chk_{cand_addr}"):
                    bal_now = get_erc20_balance(
                        PARAMS["TOKEN_ADDRESS"], cand_addr, int(PARAMS["TOKEN_DECIMALS"])
                    )
                    st.session_state[f"bal_{cand_addr}"] = bal_now
                if f"bal_{cand_addr}" in st.session_state:
                    c3.caption(f"Saldo attuale: {format_num(st.session_state[f'bal_{cand_addr}'], 0)} WINR")

                if c4.button("➕ Aggiungi al cluster", key=f"add_{cand_addr}"):
                    add_wallet_to_db(cand_addr, f"Collegato ({cand_addr[:8]})")
                    with st.spinner("Sincronizzazione storico del nuovo wallet..."):
                        run_sync(force=True)
                    st.rerun()

    with tab_txs:
        if df_tx.empty:
            st.info("Nessuna transazione registrata.")
        else:
            f1, f2 = st.columns([2, 2])
            all_types = sorted(df_tx["Tipo"].unique().tolist())
            sel_types = f1.multiselect("Filtra per tipo operazione", all_types, default=all_types)
            search_tx = f2.text_input("Cerca per indirizzo o Tx Hash")

            df_filtered = df_tx[df_tx["Tipo"].isin(sel_types)].copy()
            if search_tx.strip():
                q = search_tx.strip().lower()
                df_filtered = df_filtered[
                    df_filtered["from_raw"].str.contains(q)
                    | df_filtered["to_raw"].str.contains(q)
                    | df_filtered["Tx Hash"].str.lower().str.contains(q)
                ]

            df_display = df_filtered.sort_values("timestamp", ascending=False)[
                [
                    "Data (UTC)",
                    "Tipo",
                    "Quantita WINR",
                    "Prezzo Esec. ($)",
                    "Controvalore ($)",
                    "Da",
                    "A",
                    "Saldo Cumulativo WINR",
                    "Arbiscan",
                ]
            ]

            st.dataframe(
                df_display,
                use_container_width=True,
                hide_index=True,
                column_config={
                    "Quantita WINR": st.column_config.NumberColumn(format="%.2f"),
                    "Prezzo Esec. ($)": st.column_config.NumberColumn(format="$%.6f"),
                    "Controvalore ($)": st.column_config.NumberColumn(format="$%.2f"),
                    "Saldo Cumulativo WINR": st.column_config.NumberColumn(format="%.2f"),
                    "Arbiscan": st.column_config.LinkColumn("Tx", display_text="Vedi"),
                },
            )

            csv_bytes = df_display.to_csv(index=False).encode("utf-8")
            st.download_button(
                label="📥 Scarica storico completo in CSV",
                data=csv_bytes,
                file_name="winr_whale_monitor_storico.csv",
                mime="text/csv",
            )

    conn.close()


if __name__ == "__main__":
    main()
