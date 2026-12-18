import glob
import os
import pandas as pd
import matplotlib.pyplot as plt

os.makedirs("reports/figures", exist_ok=True)

def read(name):
    return pd.read_csv(glob.glob(f"data/gold/{name}/part-*.csv")[0],
                       keep_default_na=False, na_values=[""])

# Chart 1: trips by hour
h = read("hourly_demand")
fig, ax = plt.subplots(figsize=(9, 4))
for weekend, g in h.groupby("is_weekend"):
    ax.plot(g.pickup_hour, g.trips, marker="o", label="Weekend" if weekend else "Weekday")
ax.set(title="Trips by hour of day", xlabel="Hour", ylabel="Trips")
ax.legend()
fig.savefig("reports/figures/1_hourly_demand.png", dpi=150, bbox_inches="tight")

# Chart 2: top zones by revenue
z = read("top_pickup_zones").sort_values("revenue")
fig, ax = plt.subplots(figsize=(8, 6))
ax.barh(z.pu_zone, z.revenue / 1e6)
ax.set(title="Top 15 pickup zones by revenue", xlabel="Million USD")
fig.savefig("reports/figures/2_top_zones.png", dpi=150, bbox_inches="tight")

# Chart 3: monthly trips
m = read("monthly_trend")
fig, ax = plt.subplots(figsize=(7, 4))
ax.bar(m.pickup_month, m.trips / 1e6)
ax.set(title="Trips per month", ylabel="Millions")
fig.savefig("reports/figures/3_monthly.png", dpi=150, bbox_inches="tight")

# Chart 4: average fare by borough
b = read("borough_summary")
b = b[~b.pu_borough.isin(["Unknown", "N/A", "EWR"])]
fig, ax = plt.subplots(figsize=(8, 4))
ax.bar(b.pu_borough, b.avg_fare)
ax.set(title="Average fare by borough", ylabel="USD")
plt.setp(ax.get_xticklabels(), rotation=30)
fig.savefig("reports/figures/4_borough_fare.png", dpi=150, bbox_inches="tight")

# Chart 5: tip % by payment type
t = read("tip_by_payment")
fig, ax = plt.subplots(figsize=(5, 4))
ax.bar(t.payment, t.avg_tip_pct)
ax.set(title="Average tip % by payment type", ylabel="Tip %")
fig.savefig("reports/figures/5_tips.png", dpi=150, bbox_inches="tight")

print("Charts saved in reports/figures")