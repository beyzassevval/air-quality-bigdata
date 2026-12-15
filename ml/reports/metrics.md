# Model karsilastirmasi (test donemi 2016-03-01 .. 2017-02-28)

| senaryo | model | rmse | mae | r2 | alarm_precision | alarm_recall | alarm_f1 | egitim_sn |
|---|---|---|---|---|---|---|---|---|
| PM10'lu | LinearRegression | 27.86 | 18.83 | 0.887 | 0.855 | 0.822 | 0.838 | 22 |
| PM10'lu | RandomForest | 24.72 | 14.53 | 0.911 | 0.901 | 0.844 | 0.872 | 131 |
| PM10'lu | GBT | 25.57 | 14.71 | 0.904 | 0.891 | 0.852 | 0.871 | 224 |
| PM10'suz | LinearRegression | 41.95 | 27.91 | 0.743 | 0.817 | 0.698 | 0.753 | 6 |
| PM10'suz | RandomForest | 39.63 | 23.69 | 0.771 | 0.805 | 0.711 | 0.755 | 158 |
| PM10'suz | GBT | 40.98 | 24.28 | 0.755 | 0.783 | 0.728 | 0.755 | 211 |
