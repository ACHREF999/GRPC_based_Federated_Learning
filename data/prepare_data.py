import os
import urllib.request

import pandas as pd

URL = "https://raw.githubusercontent.com/stedy/Machine-Learning-with-R-datasets/master/insurance.csv"
HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "insurance.csv")

if not os.path.exists(RAW):
    urllib.request.urlretrieve(URL, RAW)

raw = pd.read_csv(RAW)

#some normalization 

df = pd.DataFrame({
    "age_10y": (raw.age - 40) / 10,
    "bmi_5": (raw.bmi - 30) / 5,
    "children": raw.children,
    "male": (raw.sex == "male").astype(int),
    "smoker": (raw.smoker == "yes").astype(int),
    "charges_k": raw.charges / 1000,
}).round(4)

north = raw.region.isin(["northeast", "northwest"])
df[north].to_csv(os.path.join(HERE, "hospital_north.csv"), index=False)
df[~north].to_csv(os.path.join(HERE, "hospital_south.csv"), index=False)
print(f"hospital_north.csv: {north.sum()} patients, hospital_south.csv: {(~north).sum()} patients")
