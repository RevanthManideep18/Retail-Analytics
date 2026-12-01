{#
  Our own generic test: fails for every row where `expression` is not TRUE.

  `is not true` (instead of `where not (...)`) matters: if the expression is
  NULL, `not (NULL)` is NULL and the row would silently pass. Here a NULL
  counts as a failure.
#}
{% test expression_is_true(model, expression) %}
select *
from {{ model }}
where ({{ expression }}) is not true
{% endtest %}
