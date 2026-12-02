{#
  Business definitions, written ONCE and used by every mart (ADR 0012).

  net_sales: what the business sold, after cancellations and discounts.
      product sales + service charges (net of refunds) + manual adjustments + discounts + cancellations
  Not in it (ADR 0012, ADR 0015):
      adjustment_amount        bad-debt write-offs: a later credit loss, not an
                               undoing of the sale (see net_sales_after_bad_debt)
      stock_adjustment_amount  inventory corrections (zero value here)
      fee_amount               marketplace and bank fees: costs, not revenue
      gift_voucher_amount      stored value: revenue only when redeemed
      unclassified_amount      codes nobody has classified yet
#}
{% macro net_sales(alias='') -%}
    {%- set p = alias ~ '.' if alias else '' -%}
    ({{ p }}product_sales_amount + {{ p }}service_charge_amount + {{ p }}manual_adjustment_amount
     + {{ p }}discount_amount + {{ p }}cancellation_amount)
{%- endmacro %}

{#
  Round a total to pence ONCE, at the end (half away from zero).
  Never round single lines and then add them up.
#}
{% macro gbp(expression) -%}
    cast(round({{ expression }}, 2) as decimal(18, 2))
{%- endmacro %}

{#
  net_sales_after_bad_debt: a NAMED management measure, net sales minus
  bad-debt write-offs. Revenue (net_sales) keeps the original sale; the
  write-off is a separate credit-loss figure. This measure shows both in
  one number, with the adjustment visible in the bridge:
      net_sales + adjustment_amount (negative) = net_sales_after_bad_debt
#}
{% macro net_sales_after_bad_debt(alias='') -%}
    {%- set p = alias ~ '.' if alias else '' -%}
    ({{ net_sales(alias) }} + {{ p }}adjustment_amount)
{%- endmacro %}
