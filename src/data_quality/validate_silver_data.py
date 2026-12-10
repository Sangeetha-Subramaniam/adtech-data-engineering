from pyspark.sql.functions import count, col



def find_duplicates(df, primary_key):
    duplicate_df = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
    )

    return duplicate_df


def validate_not_null(df, required_columns):

    invalid_condition = None

    for column_name in required_columns:
        condition = col(column_name).isNull()

        if invalid_condition is None:
            invalid_condition = condition
        else:
            invalid_condition = invalid_condition | condition

    invalid_df = df.filter(invalid_condition)
    valid_df = df.filter(~invalid_condition)

    return valid_df, invalid_df


def separate_duplicates(df, primary_key):

    duplicate_keys_df = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .select(primary_key)
    )

    duplicate_df = df.join(
        duplicate_keys_df,
        on=primary_key,
        how="inner"
    )

    valid_df = df.join(
        duplicate_keys_df,
        on=primary_key,
        how="left_anti"
    )

    return valid_df, duplicate_df