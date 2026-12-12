# 📊 StockLens — Stock Analysis & Comparison System

## 🚀 Overview

**StockLens** is an automated stock analytics system that helps users **analyze and compare companies** using fundamental and technical indicators.

Instead of predicting the market, StockLens focuses on **clarity** — transforming raw stock data into meaningful insights that support better decision-making.

---

## 🎯 Key Features

* **Automated Data Pipeline**

  * Fetches live stock data (NIFTY 50)
  * Processes and stores data in a structured format

* **Data Cleaning & Processing**

  * Handles missing values and inconsistencies
  * Normalizes financial and price data

* **Fundamental Analysis**

  * P/E Ratio
  * ROE
  * Profit Margins
  * Debt-to-Equity

* **Technical Indicators**

  * SMA (20, 50, 200)
  * EMA
  * RSI
  * MACD
  * Bollinger Bands

* **Comparative Analysis**

  * Compare companies across sectors
  * Benchmark against market index (NIFTY)

* **Alerts System**

  * Highlights unusual activity (volume spikes, signals)

* **Interactive Dashboard**

  * Sector-level insights
  * Company deep dives
  * Performance vs NIFTY
  * Visual analytics using Plotly & Dash

---

## 🏗️ System Architecture

```
Data Collection → Data Cleaning → Feature Engineering → Database → Dashboard & Insights
```

---

## 🛠️ Tech Stack

* **Language:** Python
* **Data:** pandas, numpy
* **Data Source:** yfinance
* **Database:** PostgreSQL
* **Visualization:** Plotly, Dash
* **Automation:** Python scripts + scheduler

---

## ▶ Run Locally

Install the dependencies and start the dashboard from the project root:

```bash
pip install -r requirements.txt
python app.py
```

The dashboard runs on `http://127.0.0.1:8050` and includes an in-app APScheduler job that runs the data pipeline on weekdays at 4:00 PM IST.

---

---

## 📊 Use Cases

* Compare company performance across sectors
* Analyze market trends vs NIFTY
* Identify strong vs weak performers
* Monitor unusual market signals

---

## 💡 Key Learning Outcomes

* Built a **production-style data pipeline**
* Worked with **real-world financial data**
* Implemented **technical & fundamental analysis**
* Designed an **interactive analytics dashboard**
* Integrated **database + automation + visualization**

---


## 🏁 Conclusion

StockLens bridges the gap between **raw financial data and actionable understanding**, helping users make informed comparisons without relying on speculation.

Dashboard: https://stocklens-xwro.onrender.com/
