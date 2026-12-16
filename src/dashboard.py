import pandas as pd
import streamlit as st
from deltalake import DeltaTable

st.set_page_config(page_title="SahlPay conformité", layout="wide")
st.title("SahlPay : tableau de bord conformité")

gold = DeltaTable("lake/gold/kpi_city_10min").to_pandas()
silver = pd.read_parquet("lake/silver/transactions_clean")
silver["city"] = silver["city"].astype(str)

villes = sorted(silver["city"].unique())
choix = st.multiselect("Villes", villes, default=villes)
gold = gold[gold["city"].isin(choix)]
final = silver[silver["city"].isin(choix) & silver["status"].isin(["COMPLETED", "REJECTED"])]
ok = final[final["status"] == "COMPLETED"]

c1, c2, c3 = st.columns(3)
c1.metric("Paiements validés", f"{len(ok):,}")
c2.metric("Montant encaissé (MAD)", f"{ok['amount_mad'].sum():,.0f}")
c3.metric("Taux de rejet", f"{(final['status'] == 'REJECTED').mean():.1%}")

st.subheader("Montant par fenêtre de 10 minutes")
st.line_chart(gold.pivot_table(index="debut", columns="city", values="montant_total"))

g, d = st.columns(2)
g.subheader("Taux de rejet par ville")
g.bar_chart(final.assign(rejet=final["status"] == "REJECTED").groupby("city")["rejet"].mean())
d.subheader("Montant par catégorie de commerçant")
d.bar_chart(ok.dropna(subset=["category"]).groupby("category")["amount_mad"].sum())

st.subheader("Cas inhabituels à vérifier (ce ne sont pas des preuves de fraude)")
cas = pd.read_parquet("lake/gold/graph_analysis")
st.dataframe(cas[["type_anomalie", "id", "valeur"]].astype({"type_anomalie": str})
             .sort_values(["type_anomalie", "valeur"], ascending=[True, False]),
             hide_index=True)
st.image("captures/sous_graphe_suspect.png", caption="Sous-graphe suspect")