\# 🌙 Zippto Night Owl Analytics



\## Project Overview



Zippto is a 10-minute grocery delivery platform that introduced a late-night delivery service between midnight and 4 AM across four cities.



This project analyzes whether late-night grocery deliveries generate profits or losses and evaluates the impact of free delivery on customer ordering behavior.



The analysis was performed using PySpark and Spark SQL in Databricks, with an interactive dashboard developed using Streamlit.



\## Business Problem



Zippto's CFO believes late-night delivery operations generate losses, while the Growth Team believes they encourage repeat customer orders.



The objective is to evaluate:



\- Night versus day profitability

\- Customer repeat ordering behavior

\- Delivery performance

\- Refund rates

\- City-wise profitability

\- Free-delivery experiment performance



\## Technologies Used



\- Python

\- PySpark

\- Apache Spark SQL

\- Databricks Free Edition

\- Pandas

\- Streamlit

\- GitHub



\## Project Modules



\### M1: Data Quality



Cleaned and prepared the raw order data by:



\- Removing duplicate orders

\- Excluding test orders

\- Standardizing city names

\- Converting UTC timestamps to IST

\- Handling refund records

\- Filtering delivered orders



\### M2: Unit Economics



Calculated contribution margins using revenue and operating costs.



The analysis includes:



\- Rider delivery costs

\- Packaging costs

\- Night-store operating costs

\- City-wise profitability

\- Night versus day profitability



\### M3: Business Questions



Answered 12 business questions using Spark SQL, covering order volume, GMV, profitability, delivery performance, refunds, and customer behavior.



\### M4: Experiment Analysis



Compared free-delivery and control groups to evaluate:



\- Night orders per assigned customer

\- Conversion rates

\- Average order value

\- Contribution margin

\- Statistical significance

\- Weekly ordering trends



\### M5: Interactive Dashboard



Developed a Streamlit dashboard containing:



\- Total Orders

\- Total GMV

\- Average Order Value

\- Contribution Margin per Order

\- Repeat Customer Rate

\- On-Time Delivery Percentage



The dashboard supports filtering by city, hour band, week, and experiment group.



\### M6: CFO Recommendation



Prepared a business recommendation based on profitability, customer engagement, and experiment results.



\### M7: AI Judgment



Documented how AI assisted the project, how suggestions were verified, and an example of an AI limitation.



\## Key Findings



| Metric | Result |

|---|---|

| Raw Orders | 340,249 |

| Cleaned Delivered Orders | 316,981 |

| Orders Since Launch | 173,726 |

| Night Orders Since Launch | 29,343 |

| Night Order Share | 16.89% |

| Night Contribution Margin per Order | -₹24.36 |

| Total Night Contribution | -₹714,893.05 |

| Night Repeat Rate | 85.72% |

| Free-Delivery Frequency Lift | +14.85% |



\## Business Recommendation



The analysis indicates that Night Owl currently generates a negative contribution margin.



Although customer repeat ordering is high, operating costs exceed the calculated revenue contribution.



The recommendation is to continue Night Owl as a controlled pilot while improving operational efficiency and avoiding blanket free-delivery expansion.



\## How to Run the Dashboard



1\. Clone the GitHub repository.

2\. Open the project folder in VS Code.

3\. Install dependencies:



&#x20;   pip install -r requirements.txt



4\. Start the Streamlit dashboard:



&#x20;   streamlit run app.py



5\. Open the local URL displayed in the terminal.



Note: The dashboard requires the processed dataset at `data/processed/dashboard\_data.csv`.



\## Project Deliverables



\- PySpark analysis notebooks

\- Spark SQL queries

\- Project report

\- Interactive Streamlit dashboard



\## Author



\*\*Monika V M\*\*



Computer Science and Engineering

