{#
  Generic test: nilai kolom harus di [min_value, max_value] (inklusif).
  Salah satu batas boleh dikosongkan. Null dilewati (cek null pakai not_null).
  Dibuat sendiri supaya tidak perlu package dbt_utils.
#}
{% test value_between(model, column_name, min_value=none, max_value=none) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and (
    false
    {% if min_value is not none %} or {{ column_name }} < {{ min_value }} {% endif %}
    {% if max_value is not none %} or {{ column_name }} > {{ max_value }} {% endif %}
  )

{% endtest %}
