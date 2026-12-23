# Cierre mensual de ventas

## Conexión del PyG con artesta-sales (periodos abiertos)

En lector-facturas-api, PYG_ARTESTA_SALES=1 activa la lectura de
sales.pyg_book_balances. El proceso de artesta-sales lo prepara
con SALES_PYG_INPUT=1, usando los pedidos del mismo cálculo contable y
las reglas contables del motor, no los importes operativos de Shopify.
No requiere exponer la API privada de pedidos. El PyG mantiene sus FX
habituales y aplica el traslado aprobado de SL solo después de seleccionar
los importes nativos. No alimentar el informe con paid ni con daily_sales.

Se verifica periodo abierto, cálculo correcto de menos de 35 minutos,
país de la sociedad y coincidencia de todas las referencias, divisa, bruto,
impuesto y neto con sales.book_balances. Si no está disponible, el PyG
conserva la vía anterior. El Excel mensual necesita además los datos de
sales.pyg_order_metadata del mismo cálculo: si está incompleto se bloquea
la publicación. Se respeta el detalle contable específico de LTD cuando existe.
En los cierres automáticos desde 202612, Summary y Detail están en inglés.
Summary agrupa por origen, fábrica, destino y tipo registrado. INC también
desglosa por estado y muestra su neto una sola vez. Detail incluye Delivery
date en SL (primera entrega confirmada; vacío si no consta). Los traslados
aprobados de SL se explican al pie de Detail, sin duplicar el IVA. Las
comisiones de INC y el recuento de pedidos se asignan una sola vez a la
línea principal. Las demás líneas conservan su importe por fábrica.

Al cerrar, una alerta exclusivamente de cambio del cobro no bloquea la venta
en moneda de la sociedad si se identifica el mismo pedido, mes y sociedad con
venta ya valorada y tipo positivo. Se comprueba cada cobro sin cambio contra
el recuento del cálculo. Sin venta, con otra alerta, pagos sin identificar o
cambio pendiente en ventas, se mantiene el bloqueo. No se convierte el pago,
no se da por conciliado y no se cambia el criterio del PyG abierto.

Para revertir la lectura basta desactivar PYG_ARTESTA_SALES y reiniciar
el servicio. Conservar ambas vías al menos siete días y hasta validar un
cierre mensual completo. No retirar la anterior sin aprobación explícita.

Norma de Adrià, 3 de diciembre de 2026: las ventas de SL, LTD e INC no se
recalculan después de las 23:59 del día 1 del mes siguiente, Europe/Madrid.
El cierre entra en vigor a las 00:00 del día 2, incluidos cambios de año y DST.
La captura automática se incorpora desde el cierre de noviembre de 2026 que
se estaba revisando al establecer la norma. No reinterpreta ni sustituye los
cierres históricos anteriores. El veto a recalcular fuera de plazo se aplica
a cualquier mes cerrado, incluidos los anteriores.

Desde diciembre de 2026 la publicación de ventas se ejecuta una vez por sociedad
el día 2 (Madrid). El orquestador horario sigue llamando a sales-reports para
conciliar pagos. Solo el día 2, en la llamada del mes corriente, se consultan
las sociedades pendientes para el mes anterior. Instalar antes de desplegar
`scripts/sales_export_receipts.sql`. El PyG mantiene su frecuencia habitual.

Al llegar al cierre, los libros de artesta-sales quedan bloqueados por fecha.
La primera lectura del día 2 guarda en finance.sales_period_freezes el último
cálculo validado de los 35 minutos anteriores al corte, con fábricas, entregas de SL,
traslados y comisiones de INC. Sin detalle íntegro no se publica. No se
recalculan ventas. El Excel se lee de ese cierre y se contrasta antes de
subirlo. Un bloqueo por sociedad y mes y finance.sales_export_receipts evitan
duplicados. Solo se reintentan pendientes ese mismo día. No se sustituyen
archivos existentes. El nombre definitivo es shopify_sales_{sociedad}_{AAAAMM}.xlsx.
Antes de publicar se releen los importes, repartos, grupos, totales y el pie
del detalle. El recibo registra las filas de cada tabla, no los pedidos únicos.
Los Excel payment_reconciliation siguen un proceso separado durante el mes
abierto y el día 1 del siguiente mes; no se reescriben el día 2.

Para recuperar el histórico, el Excel definitivo publicado es la referencia. Un cierre ausente en
`finance.sales_period_freezes` se conserva leyendo ese archivo original en
Finance, verificando Summary contra Detail y guardando sus importes y hash.
No se consulta Shopify para rehacer importes, no se redondea de nuevo el neto
como bruto menos IVA y no se modifica el archivo de Drive. Si falta el archivo,
hay duplicados o no es consistente, se detiene la publicación para revisión.
Los cierres ya existentes siempre tienen prioridad y no se sobrescriben.

Los PyG leen el cierre guardado. Las funciones de reparación y sincronización
rechazan las ventas fuera de plazo, aunque se soliciten manualmente mediante
la API. Los datos operativos de Shopify pueden seguir llegando; no cambian las
ventas contables cerradas. Una corrección requiere una decisión expresa y
documentada; no se reabre ni se imputa un ajuste automáticamente.

El día 2 a las 04:00 Europe/Madrid está programada en este chat una auditoría
de solo lectura por sociedad: PyG web y Excel, ventas, conciliación y extractos,
derechos de cobro, liquidaciones, comisiones y consolidado. Guarda un informe
con diferencias al céntimo y sus casos. No modifica cierres ni envía correos.

## Publicación anual de SL y consolidado

Al actualizar un PyG ya publicado se conservan las líneas históricas del propio
PyG (incluidos origen, moneda, tipo, EUR y anexo de reembolsos). El anexo no se
vuelve a restar. Se comprueba cada país con la captura mensual disponible. Una
diferencia detiene la actualización: el PyG anual no sustituye al cierre mensual.
El consolidado usa los EUR publicados sin volver a convertir las monedas. Se
excluyen los renting internos y BBVACNC del consolidado, no de la sociedad.
Se valida la versión anterior antes de actualizar en el mismo ID de Drive.

Revisión 20/12/2026, sin autorización de cambio histórico: noviembre SL publicado
422.900,03 EUR, cierre mensual y detalle congelado 423.600,87 EUR. Diferencia
+700,84 EUR: 12 movimientos REVER (+685,48) y AS-129100 (+15,36). Por país:
ES +454,58; DE +207,35; FR +23,55; NL +15,36.

Instrucción posterior de Adrià, 20/12/2026: conservar noviembre y llevar los
700,84 EUR netos al PyG de diciembre. Registro por pedido en
`finance.sl_pyg_sales_carryovers` (carga: `scripts/sl_pyg_carry_202612.sql`).
El detalle congelado de noviembre YA incluye estas operaciones. Para comparar
contra el PyG anual publicado, se resta la diferencia solo al leer esa captura
y se suma al leer diciembre, tanto abierto como congelado. No se aplica otra
vez a filas copiadas del PyG anual. La suma de los dos meses no cambia frente
al detalle mensual. La tabla `finance.ventas_pyg` conserva su perímetro base:
no hacer otra resta en noviembre ni añadir apuntes de venta, cobro o IVA.
Los abonos de diciembre AS-129100 y AS-130528 permanecen independientes.

El 20/12/2026 se detectaron diferencias previas entre el consolidado de Drive
y los PyG individuales. Para poder publicar el mes abierto, solo en los cuatro
casos siguientes el consolidado conserva sus propias ventas publicadas:

| Sociedad | Mes | Consolidado publicado | PyG individual |
|---|---|---:|---:|
| LTD (GBP) | 202609 | 27.038,33 | 26.281,88 |
| LTD (GBP) | 202610 | 28.048,80 | 28.558,00 |
| LTD (GBP) | 202611 | 55.815,27 | 56.086,91 |
| INC (USD) | 202610 | 32.087,06 | 31.888,01 |

Se lee la versión previa del consolidado, no esta tabla. Se comprueba que
`product_sales` coincide con el país en cada origen y se registra la diferencia.
No se cambia el histórico de las sociedades, ni se imputa la diferencia a
diciembre. Las diferencias quedan pendientes de conciliación. Se mantienen
los controles de ventas, totales y tipos de cambio cerrados antes de publicar.

### Revisión del PyG anual de gestión de 20/12/2026

Se autoriza corregir los Excel anuales de SL y consolidado para cargar las
ventas Shopify de ArtestaHub en adelante. Esta revisión sustituye el criterio
de conservar las cuatro diferencias del consolidado anterior. No modifica
los informes mensuales, los cobros, el IVA, las capturas ni el traslado
aprobado. El acumulado y el trimestre solo suman meses naturales terminados
en Madrid a fecha del informe. Se muestra también el mes en curso.

Fuente de la migración: instantáneas de ArtestaHub del 20/12/2026, año natural,
enero-noviembre, línea Shopify. El histórico revisado se conserva en las hojas
de origen de los PyG anuales y el registro antes/después se archiva de forma
privada con las dos copias originales. No se distribuyen importes con el código.
Los informes rechazan la antigua versión sin revisar. Las líneas XX excluidas
se conservan identificadas a cero. No se vuelve a aplicar la corrección.

Durante el mes abierto, SL toma el detalle mensual de gestoría, normalizado
a EUR, y el traslado de periodo aprobado. Se compara cada cierre disponible
por país contra la captura, con el traslado aplicado una sola vez. Las ventas
de LTD e INC provienen de las sociedades en moneda nativa. El consolidado
rechaza discrepancias históricas y redondea la venta de cada sociedad a
céntimos de EUR antes de sumar.

La primera sustitución del par de PyG anuales requiere revisión expresa,
conservando los originales. El control de publicación no admite cambios
históricos automáticos. Una vez adoptadas las copias, la lectura repetida
conserva los mismos importes y no vuelve a aplicar la diferencia.

## Tarjetas y disputas en la conciliación

La emisión de una tarjeta sin otros productos se separa del cobro de ventas
solo con cobro íntegro verificado. El canje se contrasta con transacciones
exitosas de Shopify por fecha Madrid y moneda de la sociedad, descontando
reembolsos. No se infiere un canje a partir del total del pedido.

En Payment movements se distinguen importe original, principal y comisión.
Las retiradas y recuperaciones de Shopify no son ventas ni refunds; un abono
parcial no cierra el caso. En PayPal T1110 y T1111 no son pérdidas definitivas,
T1106 liquidado se muestra con su signo y T0114 como comisión. T1112 no es
un fallo favorable. Ver https://developer.paypal.com/reports/reference/t-codes.
No se genera un asiento de gasto ni se reescriben los informes cerrados.

## Controles de ventas y logística

- El lote de ventas de `daily-data-batch` comprueba la fecha de Madrid y las
  capturas antes de cada intento y antes del commit. Ejecuta las consultas y
  los controles en una transacción. Si falla un control, llega el cierre o
  cambia la huella de las capturas, se descarta la transacción completa.
  Los SQL mensuales rechazan meses cerrados incluso fuera del programador.
  El paso 008 instala protecciones en las tablas de trabajo, el histórico
  compartido y las capturas. No ejecutar DDL manual sobre esas tablas.
- Un mes cerrado se lee de la captura también en conciliación y en los
  cobros manuales. Si falta una captura mensual obligatoria, recuperar solo
  el Excel publicado y validado. Al cambiar de año se incluye diciembre.
  El botón de regenerar no puede publicar un informe o conciliación cerrados.
- Un reembolso de SL tardío confirmado en EUR se registra como movimiento
  nuevo en el primer periodo abierto, no como corrección del cerrado.
  Se descuenta lo ya abonado según cierres consecutivos y se conserva la
  evidencia de las transacciones en `shopify.refund_balance_sl`. Los pendientes
  no se descuentan. Sin cierres consecutivos o con saldo ambiguo, revisar.
- Solo SL: en el periodo abierto, cada actualización del informe trae
  la última asignación de producción por SKU de Matrixfy y los envíos GLS/UPS.
  Se excluyen pruebas y propuestas retenidas. Un pedido mantiene una sola
  fila en Detail y su tipo aplicado. Summary desglosa por fábrica, país y tipo;
  los pedidos mixtos cuentan en cada fábrica, pero una sola vez en el total.
  El reparto usa el valor de los artículos tras descuentos, con el residuo
  de céntimos en la mayor participación. Sin base de reparto no se inventan
  ponderaciones. Fecha de recepción es la primera entrega confirmada del
  pedido en horario de Madrid, aunque queden otros paquetes por entregar.
  Se contrasta sales.live_order_deliveries con GLS/UPS. Sin confirmación
  la fecha queda vacía; no se utiliza la fecha de envío.
  Los datos logísticos se conservan tal como se publicaron. No se completan
  fechas después del cierre, tampoco cuando llega un tracking más reciente.
