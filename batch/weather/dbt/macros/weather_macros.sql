{#
  Keep a measurement only when it is physically plausible, otherwise NULL.
  Bad sensor or model values are dropped here instead of skewing the gold averages.
  A NULL input stays NULL (ifNull turns the NULL comparison into "not in range").
#}
{% macro in_range_or_null(column, low, high) -%}
    if(ifNull({{ column }} >= {{ low }} and {{ column }} <= {{ high }}, 0), {{ column }}, NULL)
{%- endmacro %}


{#
  WMO weather interpretation code -> short description
  (https://open-meteo.com/en/docs, "WMO Weather interpretation codes").
  A NULL code stays NULL, an unknown code becomes 'Other'.
#}
{% macro wmo_condition(code) -%}
    {%- set c = 'assumeNotNull(' ~ code ~ ')' -%}
    if(isNull({{ code }}), NULL, multiIf(
        {{ c }} = 0, 'Clear sky',
        {{ c }} = 1, 'Mainly clear',
        {{ c }} = 2, 'Partly cloudy',
        {{ c }} = 3, 'Overcast',
        {{ c }} IN (45, 48), 'Fog',
        {{ c }} IN (51, 53, 55), 'Drizzle',
        {{ c }} IN (56, 57), 'Freezing drizzle',
        {{ c }} IN (61, 63, 65), 'Rain',
        {{ c }} IN (66, 67), 'Freezing rain',
        {{ c }} IN (71, 73, 75), 'Snow',
        {{ c }} = 77, 'Snow grains',
        {{ c }} IN (80, 81, 82), 'Rain showers',
        {{ c }} IN (85, 86), 'Snow showers',
        {{ c }} = 95, 'Thunderstorm',
        {{ c }} IN (96, 99), 'Thunderstorm with hail',
        'Other'
    ))
{%- endmacro %}
