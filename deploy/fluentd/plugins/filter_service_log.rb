require "json"
require "time"
require "fluent/plugin/filter"

module Fluent
  module Plugin
    # Turns a line Docker sends into the document that is saved. No line is dropped:
    #
    #   - a JSON line becomes its fields, and its "time" the time of the event;
    #   - any other line, such as a panic, is kept as text in "msg", where the services write their
    #     message, with the time Docker read it.
    #
    # Both have "service": the one of the line or, without it, the name of the container.
    class ServiceLogFilter < Filter
      Fluent::Plugin.register_filter("service_log", self)

      def filter_with_time(_tag, time, record)
        # MongoDB refuses text that is not valid UTF-8
        line = record["log"].to_s.dup.force_encoding(Encoding::UTF_8).scrub
        fields = parse(line) || { "msg" => line }

        document = { "service" => record["container_name"].to_s.delete_prefix("/").delete_prefix("x-wallet-") }
        fields.each { |key, value| put(document, key.split("."), value) }

        [event_time(fields["time"]) || time, document]
      end

      private

      # The fields of a JSON object, nil for anything else
      def parse(line)
        fields = JSON.parse(line)
        fields if fields.is_a?(Hash)
      rescue JSON::ParserError
        nil
      end

      def event_time(value)
        Fluent::EventTime.from_time(Time.iso8601(value)) if value.is_a?(String)
      rescue ArgumentError
        nil
      end

      # Turns the dots of a key into nested objects, as MongoDB queries read them: "evt.name"
      # becomes { "evt" => { "name" => ... } }. A key can be both a value and a parent, such as
      # "error" and "error.code": the value is then the "message" of the object.
      def put(object, path, value)
        # A key made only of dots has no parts
        return if path.empty?

        *parents, name = path

        parents.each do |parent|
          object[parent] = { "message" => object[parent] } if object.key?(parent) && !object[parent].is_a?(Hash)
          object = (object[parent] ||= {})
        end

        if !object[name].is_a?(Hash)
          object[name] = value
        elsif value.is_a?(Hash)
          object[name].merge!(value)
        else
          object[name]["message"] = value
        end
      end
    end
  end
end
