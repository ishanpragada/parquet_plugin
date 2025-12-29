#pragma once
// type_mapping.h — MariaDB ↔ Arrow type bridge
//
// Centralises every SQL-to-Arrow (and back) mapping so the rest of
// the plugin never has to think about type translation.

#include <arrow/api.h>
#include <mysql/plugin.h>
#include <field.h>

#include <memory>
#include <string>
#include <stdexcept>

namespace parquet_iceberg {

// -------------------------------------------------------------------------
// Arrow type for a given MariaDB Field
// -------------------------------------------------------------------------
inline std::shared_ptr<arrow::DataType> field_to_arrow_type(const Field *field) {
    switch (field->type()) {
        // -- Integer family --------------------------------------------------
        case MYSQL_TYPE_TINY:
            return field->is_unsigned() ? arrow::uint8()  : arrow::int8();
        case MYSQL_TYPE_SHORT:
            return field->is_unsigned() ? arrow::uint16() : arrow::int16();
        case MYSQL_TYPE_INT24:
        case MYSQL_TYPE_LONG:
            return field->is_unsigned() ? arrow::uint32() : arrow::int32();
        case MYSQL_TYPE_LONGLONG:
            return field->is_unsigned() ? arrow::uint64() : arrow::int64();

        // -- Floating point --------------------------------------------------
        case MYSQL_TYPE_FLOAT:
            return arrow::float32();
        case MYSQL_TYPE_DOUBLE:
            return arrow::float64();

        // -- Decimal ---------------------------------------------------------
        case MYSQL_TYPE_DECIMAL:
        case MYSQL_TYPE_NEWDECIMAL: {
            // Arrow Decimal128 with (precision, scale)
            uint32_t precision = field->field_length;
            uint32_t scale     = field->decimals();
            if (precision > 38) precision = 38;  // Decimal128 max
            return arrow::decimal128(precision, scale);
        }

        // -- String / binary -------------------------------------------------
        case MYSQL_TYPE_VARCHAR:
        case MYSQL_TYPE_VAR_STRING:
        case MYSQL_TYPE_STRING:
            if (field->binary())
                return arrow::binary();
            return arrow::utf8();

        case MYSQL_TYPE_BLOB:
        case MYSQL_TYPE_TINY_BLOB:
        case MYSQL_TYPE_MEDIUM_BLOB:
        case MYSQL_TYPE_LONG_BLOB:
            if (field->binary())
                return arrow::large_binary();
            return arrow::large_utf8();

        // -- Temporal --------------------------------------------------------
        case MYSQL_TYPE_DATE:
        case MYSQL_TYPE_NEWDATE:
            return arrow::date32();

        case MYSQL_TYPE_TIME:
        case MYSQL_TYPE_TIME2:
            return arrow::time64(arrow::TimeUnit::MICRO);

        case MYSQL_TYPE_DATETIME:
        case MYSQL_TYPE_DATETIME2:
        case MYSQL_TYPE_TIMESTAMP:
        case MYSQL_TYPE_TIMESTAMP2:
            return arrow::timestamp(arrow::TimeUnit::MICRO, "UTC");

        case MYSQL_TYPE_YEAR:
            return arrow::int16();

        // -- Bit -------------------------------------------------------------
        case MYSQL_TYPE_BIT:
            return arrow::uint64();

        // -- JSON / geometry (store as strings/binary) -----------------------
        case MYSQL_TYPE_JSON:
            return arrow::utf8();
        case MYSQL_TYPE_GEOMETRY:
            return arrow::binary();

        // -- Enum / Set (stored as strings) ----------------------------------
        case MYSQL_TYPE_ENUM:
        case MYSQL_TYPE_SET:
            return arrow::utf8();

        default:
            return arrow::utf8();  // safe fallback
    }
}

// -------------------------------------------------------------------------
// Build a full Arrow schema from a MariaDB TABLE descriptor
// -------------------------------------------------------------------------
inline std::shared_ptr<arrow::Schema> table_to_arrow_schema(TABLE *table) {
    arrow::FieldVector fields;
    fields.reserve(table->s->fields);
    for (uint i = 0; i < table->s->fields; ++i) {
        Field *f = table->field[i];
        bool nullable = f->is_nullable();
        fields.push_back(arrow::field(f->field_name.str,
                                       field_to_arrow_type(f),
                                       nullable));
    }
    return arrow::schema(std::move(fields));
}

// -------------------------------------------------------------------------
// Iceberg type string (used in Iceberg metadata JSON)
// -------------------------------------------------------------------------
inline std::string arrow_type_to_iceberg(const std::shared_ptr<arrow::DataType> &dt) {
    switch (dt->id()) {
        case arrow::Type::BOOL:    return "boolean";
        case arrow::Type::INT8:    return "int";
        case arrow::Type::INT16:   return "int";
        case arrow::Type::INT32:   return "int";
        case arrow::Type::INT64:   return "long";
        case arrow::Type::UINT8:   return "int";
        case arrow::Type::UINT16:  return "int";
        case arrow::Type::UINT32:  return "int";
        case arrow::Type::UINT64:  return "long";
        case arrow::Type::FLOAT:   return "float";
        case arrow::Type::DOUBLE:  return "double";
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
            return "string";
        case arrow::Type::BINARY:
        case arrow::Type::LARGE_BINARY:
            return "binary";
        case arrow::Type::DATE32:
        case arrow::Type::DATE64:
            return "date";
        case arrow::Type::TIME64:
            return "time";
        case arrow::Type::TIMESTAMP:
            return "timestamptz";
        case arrow::Type::DECIMAL128: {
            auto dec = std::static_pointer_cast<arrow::Decimal128Type>(dt);
            return "decimal(" + std::to_string(dec->precision()) + "," +
                   std::to_string(dec->scale()) + ")";
        }
        default:
            return "string";
    }
}

}  // namespace parquet_iceberg

// [PR#5]: Field_new_decimal::precision = total digits; field->decimals() = scale only
// [PR#6]: field->decimals() is FSP 0-6; clamp to SECOND/MILLI/MICRO Arrow timestamp unit
