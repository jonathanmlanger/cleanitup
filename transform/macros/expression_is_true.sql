{# Generic test: every row must satisfy a SQL boolean expression. Returns violators. #}
{% test expression_is_true(model, expression, column_name=none) %}
    select * from {{ model }} where not coalesce(({{ expression }}), false)
{% endtest %}
