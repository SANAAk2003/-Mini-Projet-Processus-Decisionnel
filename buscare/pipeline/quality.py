"""Contrôles Great Expectations à l'entrée de la couche Silver."""
import great_expectations as gx
import great_expectations.expectations as gxe

from pipeline.transforms import RANGES, REQUIRED


def validate(df, name="telemetry"):
    """Valide un DataFrame Spark ; retourne (succès, liste de résultats par règle)."""
    context = gx.get_context(mode="ephemeral")
    batch = (context.data_sources.add_spark(name=f"src_{name}")
             .add_dataframe_asset(name=name)
             .add_batch_definition_whole_dataframe("all")
             .get_batch(batch_parameters={"dataframe": df}))
    suite = gx.ExpectationSuite(name=name)
    for column in REQUIRED:
        suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=column))
    for column, (low, high) in RANGES.items():
        suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column=column, min_value=low, max_value=high))
    suite.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="msg_id"))
    result = batch.validate(suite)
    rows = [{"regle": r.expectation_config.type,
             "colonne": r.expectation_config.kwargs.get("column"),
             "succes": bool(r.success),
             "nb_invalides": int(r.result.get("unexpected_count") or 0)}
            for r in result.results]
    return bool(result.success), rows
