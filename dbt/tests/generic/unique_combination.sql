{#
  Our second generic test: the combination of `columns` is unique.
  Used to test the grain of tables keyed by more than one column.
#}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as rows_with_this_key
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
