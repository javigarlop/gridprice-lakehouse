# Privacy

gridprice-lakehouse is a portfolio project. **All personal data in it is synthetic.**

- **Customers, meters and meter readings** are generated with Faker. Names, addresses, IBANs and
  consumption profiles are fake and don't describe any real person or household.
- **Electricity prices** are public day-ahead market data from the
  [ENTSO-E Transparency Platform](https://transparency.entsoe.eu/). They contain no personal data.

No real personal data is collected, stored or processed, and none should ever be added. The
PII masking, tokenization vault and GDPR erasure flow exist to show how a real system would
handle such data, and they are tested only against the synthetic records.

The production target runs on Databricks Free Edition, which is for non-commercial use and
whose terms allow Databricks to use workspace data. That's another reason only public and
synthetic data goes into this project.
