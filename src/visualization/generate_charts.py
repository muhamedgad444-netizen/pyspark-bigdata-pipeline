"""
NYC Taxi Data Visualization — Generates analysis charts from cleaned data.

Produces the following visualizations:
1. Rides by Hour of Day (bar chart)
2. Average Fare by Day of Week (bar chart)
3. Trip Distance Distribution (histogram)
4. Top 20 Pickup Zones (horizontal bar)
5. Rush Hour vs Normal Hour comparison
6. Cluster Hotspot Analysis (if clustering results exist)
"""
import os
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
CLEANED_DIR = os.path.join(PROJECT_ROOT, 'data', 'cleaned', 'taxi_cleaned.parquet')
RESULTS_DIR = os.path.join(PROJECT_ROOT, 'data', 'results')
VIZ_DIR = os.path.join(PROJECT_ROOT, 'visualizations')
os.makedirs(VIZ_DIR, exist_ok=True)

# Style
plt.rcParams.update({
    'figure.facecolor': '#0d1117',
    'axes.facecolor': '#161b22',
    'axes.edgecolor': '#30363d',
    'axes.labelcolor': '#c9d1d9',
    'text.color': '#c9d1d9',
    'xtick.color': '#8b949e',
    'ytick.color': '#8b949e',
    'grid.color': '#21262d',
    'font.family': 'sans-serif',
    'font.size': 11,
})

COLORS = ['#58a6ff', '#3fb950', '#f0883e', '#f778ba', '#bc8cff',
          '#79c0ff', '#56d364', '#d29922', '#ff7b72', '#a5d6ff']


def load_data():
    print("Loading cleaned data...")
    df = pd.read_parquet(CLEANED_DIR)
    print(f"  Loaded {len(df):,} rows")
    return df


def plot_rides_by_hour(df):
    fig, ax = plt.subplots(figsize=(12, 6))
    hourly = df.groupby('pickup_hour').size()
    bars = ax.bar(hourly.index, hourly.values, color=COLORS[0], alpha=0.85, edgecolor='none')
    ax.set_xlabel('Hour of Day')
    ax.set_ylabel('Number of Rides')
    ax.set_title('NYC Taxi Rides by Hour of Day', fontsize=16, fontweight='bold')
    ax.set_xticks(range(24))
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda x, _: f'{x/1e6:.1f}M' if x >= 1e6 else f'{x/1e3:.0f}K'))
    ax.grid(axis='y', alpha=0.3)
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '01_rides_by_hour.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def plot_fare_by_day(df):
    fig, ax = plt.subplots(figsize=(10, 6))
    day_labels = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat']
    daily = df.groupby('pickup_day_of_week')['fare_amount'].mean()
    bars = ax.bar([day_labels[i-1] for i in daily.index], daily.values, color=COLORS[1], alpha=0.85)
    ax.set_xlabel('Day of Week')
    ax.set_ylabel('Average Fare ($)')
    ax.set_title('Average Fare by Day of Week', fontsize=16, fontweight='bold')
    ax.grid(axis='y', alpha=0.3)
    for bar, val in zip(bars, daily.values):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.2,
                f'${val:.2f}', ha='center', va='bottom', fontsize=10, color='#c9d1d9')
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '02_fare_by_day.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def plot_distance_distribution(df):
    fig, ax = plt.subplots(figsize=(12, 6))
    distances = df['trip_distance'][df['trip_distance'] <= 30]
    ax.hist(distances, bins=60, color=COLORS[2], alpha=0.85, edgecolor='none')
    ax.set_xlabel('Trip Distance (miles)')
    ax.set_ylabel('Frequency')
    ax.set_title('Trip Distance Distribution', fontsize=16, fontweight='bold')
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda x, _: f'{x/1e6:.1f}M' if x >= 1e6 else f'{x/1e3:.0f}K'))
    ax.grid(axis='y', alpha=0.3)
    median_dist = distances.median()
    ax.axvline(median_dist, color=COLORS[4], linestyle='--', linewidth=2, label=f'Median: {median_dist:.1f} mi')
    ax.legend()
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '03_distance_distribution.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def plot_top_zones(df):
    fig, ax = plt.subplots(figsize=(12, 8))
    top = df.groupby('PULocationID').size().nlargest(20).sort_values()
    ax.barh(top.index.astype(str), top.values, color=COLORS[3], alpha=0.85)
    ax.set_xlabel('Number of Rides')
    ax.set_ylabel('Pickup Zone ID')
    ax.set_title('Top 20 Busiest Pickup Zones', fontsize=16, fontweight='bold')
    ax.xaxis.set_major_formatter(ticker.FuncFormatter(lambda x, _: f'{x/1e6:.1f}M' if x >= 1e6 else f'{x/1e3:.0f}K'))
    ax.grid(axis='x', alpha=0.3)
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '04_top_zones.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def plot_rush_hour_comparison(df):
    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    rush = df[df['is_rush_hour'] == True]
    normal = df[df['is_rush_hour'] == False]

    labels = ['Rush Hour', 'Normal']
    avg_fares = [rush['fare_amount'].mean(), normal['fare_amount'].mean()]
    avg_dist = [rush['trip_distance'].mean(), normal['trip_distance'].mean()]

    axes[0].bar(labels, avg_fares, color=[COLORS[0], COLORS[5]], alpha=0.85)
    axes[0].set_title('Average Fare', fontsize=14, fontweight='bold')
    axes[0].set_ylabel('Fare ($)')
    for i, v in enumerate(avg_fares):
        axes[0].text(i, v + 0.2, f'${v:.2f}', ha='center', fontsize=12, color='#c9d1d9')

    axes[1].bar(labels, avg_dist, color=[COLORS[0], COLORS[5]], alpha=0.85)
    axes[1].set_title('Average Distance', fontsize=14, fontweight='bold')
    axes[1].set_ylabel('Miles')
    for i, v in enumerate(avg_dist):
        axes[1].text(i, v + 0.05, f'{v:.2f}', ha='center', fontsize=12, color='#c9d1d9')

    fig.suptitle('Rush Hour vs Normal: Fare & Distance', fontsize=16, fontweight='bold', y=1.02)
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '05_rush_hour_comparison.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def plot_hotspot_clusters():
    hotspot_path = os.path.join(RESULTS_DIR, 'pickup_hotspots.parquet')
    if not os.path.exists(hotspot_path):
        print("  Skipping hotspot plot — run ML models first.")
        return
    df = pd.read_parquet(hotspot_path)
    fig, ax = plt.subplots(figsize=(12, 7))
    for cid in sorted(df['cluster'].unique()):
        subset = df[df['cluster'] == cid]
        ax.scatter(subset['avg_distance'], subset['avg_fare'],
                   s=subset['total_rides'] / 500 + 20,
                   color=COLORS[cid % len(COLORS)], alpha=0.7,
                   label=f'Cluster {cid} ({len(subset)} zones)')
    ax.set_xlabel('Avg Trip Distance (miles)')
    ax.set_ylabel('Avg Fare ($)')
    ax.set_title('Pickup Zone Clusters by Distance & Fare', fontsize=16, fontweight='bold')
    ax.legend(loc='upper left')
    ax.grid(alpha=0.3)
    plt.tight_layout()
    path = os.path.join(VIZ_DIR, '06_hotspot_clusters.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {path}")


def main():
    print("=" * 60)
    print("  NYC Taxi Data Visualization Pipeline")
    print("=" * 60)
    df = load_data()

    plot_rides_by_hour(df)
    plot_fare_by_day(df)
    plot_distance_distribution(df)
    plot_top_zones(df)
    plot_rush_hour_comparison(df)
    plot_hotspot_clusters()

    print(f"\n  All charts saved to: {VIZ_DIR}")


if __name__ == "__main__":
    main()
